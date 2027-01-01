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

run "fixture_filtering_grouping_and_cap" {
  command = plan

  variables {
    project_id      = "apache-beam-testing"
    users_yaml_path = "./tests/fixtures/users.yml"
    service_accounts = {
      short_id = {
        account_id    = "fixture-sa"
        default_roles = ["roles/logging.logWriter", "roles/viewer"]
      }
      full_email_with_cap = {
        account_id    = "fixture-sa@apache-beam-testing.iam.gserviceaccount.com"
        default_roles = ["roles/logging.logWriter"]
      }
      resource_name = {
        account_id    = "projects/apache-beam-testing/serviceAccounts/fixture-sa@apache-beam-testing.iam.gserviceaccount.com"
        default_roles = ["roles/logging.logWriter", "roles/monitoring.metricWriter"]
      }
      no_perms = {
        account_id    = "fixture-no-perms"
        default_roles = ["roles/viewer"]
      }
      null_perms = {
        account_id    = "fixture-null-perms"
        default_roles = ["roles/viewer"]
      }
      human_ignored = {
        account_id    = "fixture-human@google.com"
        default_roles = ["roles/viewer"]
      }
      retired = {
        account_id    = "retired-sa"
        default_roles = ["roles/editor"]
      }
    }
    canonical_allowed_roles = {
      full_email_with_cap = [
        "roles/owner",
        "roles/logging.logWriter",
        "roles/artifactregistry.reader",
        "projects/apache-beam-testing/roles/custom_role",
        "roles/monitoring.metricWriter",
        "roles/storage.admin",
      ]
      resource_name = null
    }
  }

  assert {
    condition     = output.roles["short_id"] == toset(["roles/logging.logWriter"])
    error_message = "Default intersection cap must keep only roles present in both users.yml and default_roles."
  }

  assert {
    condition = output.roles["full_email_with_cap"] == toset([
      "roles/logging.logWriter",
      "roles/artifactregistry.reader",
      "projects/apache-beam-testing/roles/custom_role",
      "roles/monitoring.metricWriter",
    ])
    error_message = "Must resolve full email, merge duplicate email entries, replace PROJECT-ID, ignore null permission items, retain empty expiry_date roles, exclude roles/owner and non-empty expiry_date bindings, and cap via canonical_allowed_roles."
  }

  assert {
    condition = output.roles["resource_name"] == toset([
      "roles/logging.logWriter",
      "roles/monitoring.metricWriter",
    ])
    error_message = "Must strip projects/<project>/serviceAccounts/ prefix and fall back to default_roles when canonical_allowed_roles[key] is null."
  }

  assert {
    condition     = length(output.roles["no_perms"]) == 0 && length(output.roles["null_perms"]) == 0
    error_message = "Entries with omitted or null permissions must resolve to an empty set without errors."
  }

  assert {
    condition     = length(output.roles["human_ignored"]) == 0
    error_message = "Non-serviceAccount principals must not be resolved."
  }

  assert {
    condition     = length(output.roles["retired"]) == 0
    error_message = "Service accounts absent from users.yml must resolve to an empty set."
  }
}

run "real_users_yml_smoke" {
  command = plan

  variables {
    project_id              = "apache-beam-testing"
    canonical_project_id    = null
    users_yaml_path         = null
    canonical_allowed_roles = null
    service_accounts = {
      playground = {
        account_id    = "prod-playground-sa"
        default_roles = ["roles/datastore.viewer", "roles/viewer"]
      }
    }
  }

  assert {
    condition     = output.roles["playground"] == toset(["roles/datastore.viewer"])
    error_message = "Null canonical_project_id, users_yaml_path, and canonical_allowed_roles must fall back to apache-beam-testing, infra/iam/users.yml, and default_roles."
  }
}

run "external_project_uses_default_roles" {
  command = plan

  variables {
    project_id      = "custom-external-project"
    users_yaml_path = "./tests/fixtures/does-not-exist.yml"
    service_accounts = {
      playground = {
        account_id    = "prod-playground-sa"
        default_roles = ["roles/datastore.viewer", "roles/artifactregistry.reader"]
      }
    }
    canonical_allowed_roles = {
      playground = ["roles/editor"]
    }
  }

  assert {
    condition     = output.roles["playground"] == toset(["roles/datastore.viewer", "roles/artifactregistry.reader"])
    error_message = "Non-canonical projects must skip reading users.yml and ignore canonical_allowed_roles."
  }
}

run "invalid_canonical_allowed_roles_key_fails" {
  command = plan

  variables {
    project_id      = "apache-beam-testing"
    users_yaml_path = "./tests/fixtures/users.yml"
    service_accounts = {
      gke_node = {
        account_id    = "fixture-sa"
        default_roles = ["roles/logging.logWriter"]
      }
    }
    canonical_allowed_roles = {
      gke_nodes = ["roles/logging.logWriter"]
    }
  }

  expect_failures = [
    output.roles,
  ]
}
