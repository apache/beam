#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

"""Script for downloading GitHub Actions artifacts from 'Build python wheels' workflow."""
import argparse
import itertools
import os
import pprint
import shutil
import sys
import tempfile
import time
import zipfile

import dateutil.parser
import requests

GH_API_URL_WORKLOW_FMT = "https://api.github.com/repos/{repo_url}/actions/workflows/build_wheels.yml"
GH_API_URL_WORKFLOW_RUNS_FMT = "https://api.github.com/repos/{repo_url}/actions/workflows/{workflow_id}/runs?branch={ref}"
GH_API_URL_WORKFLOW_RUN_FMT = "https://api.github.com/repos/{repo_url}/actions/runs/{run_id}"
GH_API_URL_REPO_ARTIFACTS_FMT = "https://api.github.com/repos/{repo_url}/actions/artifacts"
GH_WEB_URL_WORKLOW_RUN_FMT = "https://github.com/{repo_url}/actions/runs/{run_id}"
RC_METADATA_ARTIFACT_FMT = "rc-metadata-{rc_tag}-{release_commit}"
ACTIVE_RUN_STATUSES = ("queued", "in_progress", "waiting", "pending", "requested")
MAX_ARTIFACT_SEARCH_PAGES = 10


def parse_arguments():
  """
  Gets all neccessary data from the user by parsing arguments or asking for input.
  Return: github_token, repo_url, rc_tag, release_commit, artifacts_dir, rc_number, skip_prompts, run_id
  """
  parser = argparse.ArgumentParser(
      description=
      "Script for downloading GitHub Actions artifacts from 'Build python wheels' workflow."
  )
  parser.add_argument("--github-token-var", required=False, default='GITHUB_TOKEN')
  parser.add_argument("--repo-url", required=True)
  parser.add_argument("--rc-tag", required=True)
  parser.add_argument("--release-commit", required=True)
  parser.add_argument("--artifacts_dir", required=True)
  parser.add_argument("--rc_number", required=False, default="")
  parser.add_argument("--yes", required=False, default=False)
  parser.add_argument("--run-id", required=False, default=None, type=int)

  args = parser.parse_args()
  github_token = get_github_token(args.github_token_var)

  print("You passed following arguments:")
  pprint.pprint({**vars(args), **{"github_token": "***" if github_token else ""}})

  if not args.yes and not get_yes_or_no_answer("Do you want to continue?"):
    print("You said NO. Quitting ...")
    sys.exit(1)

  repo_url = args.repo_url
  rc_tag = args.rc_tag
  release_commit = args.release_commit
  artifacts_dir = args.artifacts_dir if os.path.isabs(args.artifacts_dir) \
    else os.path.abspath(args.artifacts_dir)
  rc_number = args.rc_number
  skip_prompts = args.yes
  run_id = args.run_id

  return (
      github_token,
      repo_url,
      rc_tag,
      release_commit,
      artifacts_dir,
      rc_number,
      skip_prompts,
      run_id,
  )


def get_github_token(github_token_var):
  """Get GitHub token from env or ask for it and print basic information about it."""
  if github_token_var in os.environ:
    return os.environ[github_token_var]

  url = "https://docs.github.com/en/github/authenticating-to-github/creating-a-personal-access-token"
  message = (
      f"You need to have a github access token with public_repo scope. "
      f"More info about creating access tokens can be found here {url}")
  print(message)
  github_token = input("Enter github token: ")
  if not github_token:
    return ask_for_github_token()
  return github_token


def request_url(url, github_token, return_json=True, *args, **kwargs):
  """Helper function for making requests authorized by GitHub token."""
  r = requests.get(url, *args, auth=("token", github_token), **kwargs)
  if return_json:
    r.raise_for_status()
    return r.json()
  return r


def safe_get(data, key, url=None):
  """Looks up attribute values from a parsed JSON HTTP response."""
  if key not in data:
    message = f'There is missing key: "{key}" in response data: {data}.'
    if url:
      message += f" Requested url: {url}"
    raise ValueError(message)
  return data.get(key)


def get_yes_or_no_answer(question):
  """Asks yes or no question."""
  reply = str(input(question + " 'y' or 'n'): ")).lower().strip()
  if reply == "y":
    return True
  elif reply == "n":
    return False
  else:
    return get_yes_or_no_answer("Please enter")


def get_build_wheels_workflow_id(repo_url, github_token):
  """Gets the ID of the Github Actions workflow responsible for building wheels."""
  url = GH_API_URL_WORKLOW_FMT.format(repo_url=repo_url)
  data = request_url(url, github_token)
  return safe_get(data, "id", url)


def get_single_workflow_run_data(run_id, repo_url, github_token):
  """Gets single workflow run data (github api payload)."""
  url = GH_API_URL_WORKFLOW_RUN_FMT.format(repo_url=repo_url, run_id=run_id)
  print('Fetching run data: ', url)
  return request_url(url, github_token)


def find_dispatch_run_by_metadata(
    workflow_id,
    repo_url,
    rc_tag,
    release_commit,
    github_token,
    max_pages=MAX_ARTIFACT_SEARCH_PAGES):
  """Finds the latest master workflow_dispatch run matching rc-metadata-<tag>-<commit>."""
  artifact_name = RC_METADATA_ARTIFACT_FMT.format(
      rc_tag=rc_tag, release_commit=release_commit)
  url = GH_API_URL_REPO_ARTIFACTS_FMT.format(repo_url=repo_url)
  per_page = 100

  candidate_run_ids = []
  seen = set()
  truncated = False
  total_count = None
  for page in range(1, max_pages + 1):
    data = request_url(
        url,
        github_token,
        params={
            "name": artifact_name,
            "per_page": per_page,
            "page": page,
        },
    )
    artifacts = safe_get(data, "artifacts", url)
    raw_total_count = data.get("total_count")
    if raw_total_count is not None:
      total_count = int(raw_total_count)

    for artifact in artifacts:
      if artifact.get("name") != artifact_name:
        continue
      if artifact.get("expired", False):
        continue
      wf_run = artifact.get("workflow_run") or {}
      run_id = wf_run.get("id")
      if not run_id or run_id in seen:
        continue
      if wf_run.get("head_branch") != "master":
        continue
      repo_id = wf_run.get("repository_id")
      head_repo_id = wf_run.get("head_repository_id")
      if repo_id is None or head_repo_id is None or repo_id != head_repo_id:
        continue
      seen.add(run_id)
      candidate_run_ids.append(run_id)

    if not artifacts or len(artifacts) < per_page:
      break
    if total_count is not None and page * per_page >= total_count:
      break
    if page == max_pages:
      truncated = True

  matching_runs = []
  for run_id in candidate_run_ids:
    run_data = get_single_workflow_run_data(run_id, repo_url, github_token)
    if run_data.get("workflow_id") != workflow_id:
      continue
    if run_data.get("event") != "workflow_dispatch":
      continue
    if run_data.get("head_branch") != "master":
      continue
    head_repo_name = (run_data.get("head_repository") or {}).get("full_name")
    if not head_repo_name or head_repo_name.lower() != repo_url.lower():
      continue
    matching_runs.append(run_data)

  if not matching_runs:
    if truncated:
      raise RuntimeError(
          f"Artifact search for '{artifact_name}' exceeded {max_pages} pages "
          f"(total_count={total_count}) without finding a valid master "
          f"workflow_dispatch run. Pass --run-id explicitly."
      )
    return None

  matching_runs.sort(
      key=lambda w: (
          dateutil.parser.parse(w.get("run_started_at") or w["created_at"]),
          dateutil.parser.parse(w["created_at"]),
      ),
      reverse=True,
  )
  return matching_runs[0]


def find_legacy_push_run(
    workflow_id, repo_url, rc_tag, release_commit, github_token):
  """Fallback for RC tags built via legacy push-on-tag trigger."""
  url = GH_API_URL_WORKFLOW_RUNS_FMT.format(
      repo_url=repo_url, workflow_id=workflow_id, ref=rc_tag)
  data = request_url(
      url,
      github_token,
      params={
          "event": "push", "tag": rc_tag
      },
  )
  runs = safe_get(data, "workflow_runs", url)
  filtered_commit_runs = [
      r for r in runs if r.get("head_sha", "") == release_commit
  ]
  if not filtered_commit_runs:
    return None

  filtered_commit_runs.sort(
      key=lambda w: (
          dateutil.parser.parse(w.get("run_started_at") or w["created_at"]),
          dateutil.parser.parse(w["created_at"]),
      ),
      reverse=True,
  )
  return filtered_commit_runs[0]


def has_active_master_dispatch_run(workflow_id, repo_url, github_token):
  """Returns True if build_wheels.yml has an active workflow_dispatch run on master."""
  url = GH_API_URL_WORKFLOW_RUNS_FMT.format(
      repo_url=repo_url, workflow_id=workflow_id, ref="master")
  data = request_url(
      url,
      github_token,
      params={
          "event": "workflow_dispatch",
          "per_page": 10,
      },
  )
  runs = safe_get(data, "workflow_runs", url)
  for r in runs:
    if r.get("status") not in ACTIVE_RUN_STATUSES:
      continue
    if r.get("event") != "workflow_dispatch":
      continue
    if r.get("head_branch") != "master":
      continue
    head_repo_name = (r.get("head_repository") or {}).get("full_name")
    if not head_repo_name or head_repo_name.lower() != repo_url.lower():
      continue
    return True
  return False


def _is_completed_unsuccessful(run_data):
  return (
      run_data is not None and
      run_data.get("status") == "completed" and
      run_data.get("conclusion") != "success")


def get_last_run_id(
    workflow_id,
    repo_url,
    rc_tag,
    release_commit,
    github_token,
    poll_timeout_seconds=180,
    poll_interval_seconds=10):
  """
  Gets id of last build_wheels.yml run for the given RC tag and commit.
  Prefers workflow_dispatch runs on master (matched via rc-metadata-<tag>-<commit>),
  falls back to legacy tag-push runs, and polls briefly if a master dispatch is still
  starting up before its metadata artifact is uploaded.
  """
  last_run = find_dispatch_run_by_metadata(
      workflow_id, repo_url, rc_tag, release_commit, github_token)

  if last_run is None:
    last_run = find_legacy_push_run(
        workflow_id, repo_url, rc_tag, release_commit, github_token)

  timed_out_with_active_run = False

  if (last_run is None or _is_completed_unsuccessful(last_run)) and poll_timeout_seconds > 0:
    deadline = time.time() + poll_timeout_seconds
    while True:
      if not has_active_master_dispatch_run(workflow_id, repo_url, github_token):
        # Final check to avoid TOCTOU if an active run uploaded metadata and completed
        # between the previous metadata lookup and has_active_master_dispatch_run().
        candidate = find_dispatch_run_by_metadata(
            workflow_id, repo_url, rc_tag, release_commit, github_token)
        if candidate is not None:
          last_run = candidate
        break

      remaining = deadline - time.time()
      if remaining <= 0:
        candidate = find_dispatch_run_by_metadata(
            workflow_id, repo_url, rc_tag, release_commit, github_token)
        if candidate is not None:
          last_run = candidate
        if last_run is None or _is_completed_unsuccessful(last_run):
          timed_out_with_active_run = True
        break

      print(
          f"Waiting for active master workflow_dispatch run of build_wheels.yml "
          f"to upload metadata for {rc_tag} ({release_commit})..."
      )
      time.sleep(min(poll_interval_seconds, remaining))
      candidate = find_dispatch_run_by_metadata(
          workflow_id, repo_url, rc_tag, release_commit, github_token)
      if candidate is not None:
        last_run = candidate
        if not _is_completed_unsuccessful(candidate):
          break

  if timed_out_with_active_run:
    prior_run_note = ""
    if last_run is not None and last_run.get("id") is not None:
      prior_id = last_run["id"]
      prior_url = GH_WEB_URL_WORKLOW_RUN_FMT.format(
          repo_url=repo_url, run_id=prior_id)
      prior_run_note = (
          f" Latest matching run was #{prior_id} "
          f"(conclusion={last_run.get('conclusion')!r}, {prior_url})."
      )
    raise Exception(
        f"Timed out after {poll_timeout_seconds}s while an active master "
        f"workflow_dispatch run of build_wheels.yml was running without "
        f"an active/successful run for RC tag {rc_tag} (commit {release_commit})."
        f"{prior_run_note} Check https://github.com/{repo_url}/actions/workflows/build_wheels.yml; "
        f"only trigger a new run if no active master dispatch for RC_TAG={rc_tag} "
        f"is in progress (re-triggering for the same RC_TAG cancels the in-progress run), "
        f"or retry / pass --run-id <RUN_ID> once ready."
    )

  if last_run is None:
    raise Exception(
        f"No build_wheels.yml run found for RC tag {rc_tag} (commit {release_commit}). "
        f"Trigger build_wheels.yml from master with RC_TAG={rc_tag}: "
        f"`gh workflow run build_wheels.yml --repo {repo_url} --ref master -f RC_TAG={rc_tag}` "
        f"or check https://github.com/{repo_url}/actions/workflows/build_wheels.yml"
    )

  last_run_id = safe_get(last_run, "id")
  print(
      f"Found last run. Event: {last_run.get('event')}, RC: {rc_tag}, "
      f"SHA: {release_commit}, created_at: '{last_run['created_at']}', id: {last_run_id}"
  )
  workflow_run_web_url = GH_WEB_URL_WORKLOW_RUN_FMT.format(
      repo_url=repo_url, run_id=last_run_id)
  print(f"Verify at {workflow_run_web_url}")
  print(
      f"GCS location corresponding to artifacts built in this run: "
      f"gs://beam-wheels-staging/{rc_tag}/{release_commit}-{last_run_id}/"
  )
  return last_run_id


def validate_overridden_run(
    run_id, workflow_id, repo_url, rc_tag, release_commit, github_token):
  """Validates that an explicit --run-id belongs to build_wheels.yml for the expected repo/ref."""
  run_data = get_single_workflow_run_data(run_id, repo_url, github_token)
  if run_data.get("workflow_id") != workflow_id:
    raise ValueError(
        f"Run {run_id} belongs to workflow_id={run_data.get('workflow_id')}, "
        f"expected build_wheels.yml workflow_id={workflow_id}."
    )
  head_repo_name = (run_data.get("head_repository") or {}).get("full_name")
  if not head_repo_name or head_repo_name.lower() != repo_url.lower():
    raise ValueError(
        f"Run {run_id} head_repository={head_repo_name!r} does not match {repo_url!r}."
    )
  event = run_data.get("event")
  head_branch = run_data.get("head_branch")
  if event == "workflow_dispatch":
    if head_branch != "master":
      raise ValueError(
          f"Run {run_id} workflow_dispatch head_branch={head_branch!r}, expected 'master'."
      )
  elif event == "push":
    if head_branch != rc_tag or run_data.get("head_sha") != release_commit:
      raise ValueError(
          f"Run {run_id} push run has head_branch={head_branch!r}, "
          f"head_sha={run_data.get('head_sha')!r}; expected {rc_tag!r} @ {release_commit!r}."
      )
  else:
    raise ValueError(
        f"Run {run_id} has unsupported event {event!r}; expected 'workflow_dispatch' or 'push'."
    )
  return run_data


def validate_overridden_run_metadata(
    run_id, run_data, repo_url, rc_tag, release_commit, github_token):
  """Verifies a completed workflow_dispatch --run-id built the requested RC tag and commit."""
  if run_data.get("event") != "workflow_dispatch":
    return
  expected_artifact = RC_METADATA_ARTIFACT_FMT.format(
      rc_tag=rc_tag, release_commit=release_commit)
  artifacts_url = safe_get(run_data, "artifacts_url")
  data_artifacts = request_url(artifacts_url + "?per_page=100", github_token)
  artifacts = safe_get(data_artifacts, "artifacts", artifacts_url)
  total_count = safe_get(data_artifacts, "total_count", artifacts_url)
  if int(total_count) != len(artifacts):
    raise RuntimeError(
        f"Expected total count {total_count} different than returned list length {len(artifacts)}"
    )
  has_metadata = any(
      a.get("name") == expected_artifact and not a.get("expired", False)
      for a in artifacts
  )
  if not has_metadata:
    run_web_url = GH_WEB_URL_WORKLOW_RUN_FMT.format(
        repo_url=repo_url, run_id=run_id)
    raise ValueError(
        f"Run {run_id} ({run_web_url}) is missing non-expired metadata artifact "
        f"'{expected_artifact}'; refusing to stage artifacts from an unverified run."
    )


def validate_run(run_id, repo_url, github_token):
  """Validates workflow run. Verifies succesfull status and waits if run is not finished."""
  run_data = get_single_workflow_run_data(run_id, repo_url, github_token)
  status = safe_get(run_data, "status")
  conclusion = safe_get(run_data, "conclusion")

  if status == "completed" and conclusion == "success":
    return run_id
  elif status in ACTIVE_RUN_STATUSES:
    wait_for_workflow_run_to_finish(
        run_id, repo_url, status, conclusion, github_token)
  else:
    run_web_url = GH_WEB_URL_WORKLOW_RUN_FMT.format(
        repo_url=repo_url, run_id=run_id)
    raise Exception(
        f"Run unsuccessful. Status: {status}. Conclusion: {conclusion}. Check at: {run_web_url}"
    )


def wait_for_workflow_run_to_finish(
    run_id, repo_url, status, conclusion, github_token):
  """Waits for given workflow run to finish succesfully"""
  run_web_url = GH_WEB_URL_WORKLOW_RUN_FMT.format(
      repo_url=repo_url, run_id=run_id)
  print(
      f"Started waiting for Workflow run {run_id} to finish. Check on {run_web_url}"
  )
  start_time = time.time()
  last_request = start_time
  spinner = itertools.cycle(["|", "/", "-", "\\"])
  request_interval = 10

  while True:
    now = time.time()
    elapsed_time = time.strftime("%H:%M:%S", time.gmtime(now - start_time))
    print(
        f"\r {next(spinner)} Waiting to finish. Elapsed time: {elapsed_time}. "
        f"Current state: status: `{status}`, conclusion: `{conclusion}`.",
        end="",
    )

    time.sleep(0.3)
    if (now - last_request) > request_interval:
      last_request = now
      run_data = get_single_workflow_run_data(run_id, repo_url, github_token)
      status = safe_get(run_data, "status")
      conclusion = safe_get(run_data, "conclusion")
      if status in ACTIVE_RUN_STATUSES:
        continue
      elif status == "completed" and conclusion == "success":
        print(
            f"\rFinished in: {elapsed_time}. "
            f"Last state: status: `{status}`, conclusion: `{conclusion}`.",
        )
        return run_id
      else:
        print("\r")
        raise Exception(
            f"Run unsuccessful. Conclusion: {conclusion}. Check at: {run_web_url}"
        )


def prepare_directory(artifacts_dir, skip_prompts):
  """Creates given directory and asks for confirmation if directory exists before clearing it."""
  print(f"Preparing Artifacts directory: {artifacts_dir}")
  if os.path.isdir(artifacts_dir):
    question = (
        f"Found that directory already exists.\n"
        f"Any existing content in it will be erased. Proceed?\n"
        f"Your answer")
    if skip_prompts or get_yes_or_no_answer(question):
      print(f"Clearing directory: {artifacts_dir}")
      shutil.rmtree(artifacts_dir, ignore_errors=True)
    else:
      print("You said NO for clearing artifacts directory. Quitting ...")
      sys.exit(1)

  os.makedirs(artifacts_dir)


def filter_artifacts(artifacts, rc_number):
  def filter_source(artifact_name):
    if rc_number:
      return artifact_name.startswith("source_zip_rc{}".format(rc_number))
    return artifact_name.startswith("source_zip") and "_rc" not in artifact_name

  def filter_wheels(artifact_name):
    if rc_number:
      return artifact_name.startswith("wheelhouse-rc{}".format(rc_number))
    return artifact_name.startswith("wheelhouse") and "-rc" not in artifact_name

  return [a for a in artifacts if (filter_source(a["name"]) or filter_wheels(a["name"]))]

def fetch_github_artifacts(run_id, repo_url, artifacts_dir, github_token, rc_number):
  """Downloads and extracts github artifacts with source dist and wheels from given run."""
  print("Starting downloading artifacts ... (it may take a while)")
  run_data = get_single_workflow_run_data(run_id, repo_url, github_token)
  artifacts_url = safe_get(run_data, "artifacts_url")
  data_artifacts = request_url(artifacts_url + '?per_page=100', github_token)
  artifacts = safe_get(data_artifacts, "artifacts", artifacts_url)
  total_count = safe_get(data_artifacts, "total_count", artifacts_url)
  if int(total_count) != len(artifacts):
    raise RuntimeError(f"Expected total count {total_count} different than returned list length {len(artifacts)}")
  print('Filtering ', len(artifacts), ' artifacts')
  filtered_artifacts = filter_artifacts(artifacts, rc_number)
  if not filtered_artifacts:
    raise RuntimeError(
        f"No matching source or wheel artifacts found for run {run_id} "
        f"(rc_number={rc_number!r}). Found artifacts: {[a.get('name') for a in artifacts]}"
    )
  print('Preparing to download ', len(filtered_artifacts), ' artifacts')
  for artifact in filtered_artifacts:
    url = safe_get(artifact, "archive_download_url")
    name = safe_get(artifact, "name")
    size_in_bytes = safe_get(artifact, "size_in_bytes")
    print('Downloading ', size_in_bytes, ' from ', url)

    with tempfile.TemporaryDirectory() as tmp:
      temp_file_path = os.path.join(tmp, name + ".zip")
      download_single_artifact(
          url, name, size_in_bytes, temp_file_path, github_token)
      extract_single_artifact(temp_file_path, artifacts_dir)


def download_single_artifact(
    url, name, size_in_bytes, target_file_path, github_token):
  artifacts_size_mb = round(size_in_bytes / (1024 * 1024), 2)
  print(
      f"\tDownloading {name}.zip artifact (size: {artifacts_size_mb} megabytes)"
  )

  with request_url(url,
                   github_token,
                   return_json=False,
                   allow_redirects=True,
                   stream=True) as r:
    with open(target_file_path, "wb") as f:
      shutil.copyfileobj(r.raw, f)


def extract_single_artifact(file_path, output_dir):
  with zipfile.ZipFile(file_path, "r") as zip_ref:
    print(f"\tUnzipping {len(zip_ref.filelist)} files")
    zip_ref.extractall(output_dir)


if __name__ == "__main__":
  print(
      "Starting script for download GitHub Actions artifacts for Build Wheels workflow"
  )
  (
      github_token,
      repo_url,
      rc_tag,
      release_commit,
      artifacts_dir,
      rc_number,
      skip_prompts,
      run_id,
  ) = parse_arguments()

  try:
    workflow_id = get_build_wheels_workflow_id(repo_url, github_token)
    overridden_run_data = None
    if run_id is None:
      run_id = get_last_run_id(
          workflow_id, repo_url, rc_tag, release_commit, github_token)
    else:
      overridden_run_data = validate_overridden_run(
          run_id, workflow_id, repo_url, rc_tag, release_commit, github_token)
    validate_run(run_id, repo_url, github_token)
    if overridden_run_data is not None:
      validate_overridden_run_metadata(
          run_id, overridden_run_data, repo_url, rc_tag, release_commit, github_token)
    prepare_directory(artifacts_dir, skip_prompts)
    fetch_github_artifacts(run_id, repo_url, artifacts_dir, github_token, rc_number)
    print("Script finished successfully!")
    print(f"Artifacts available in directory: {artifacts_dir}")
  except KeyboardInterrupt as e:
    print("\nScript cancelled. Quitting ...")
