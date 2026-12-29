#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
#

FROM ghcr.io/actions-runner-controller/actions-runner-controller/actions-runner:ubuntu-24.04
#install BuildX
COPY --from=docker/buildx-bin:0.11.1 /buildx /usr/libexec/docker/cli-plugins/docker-buildx
RUN docker buildx install && docker buildx version


USER root
# Native build toolchain for Python C extensions and CLI tools used by workflows.
RUN apt-get update && \
    DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends build-essential time rsync openssh-client wget ripgrep && \
    rm -rf /var/lib/apt/lists/*
#Install Node
RUN curl -OL https://nodejs.org/dist/v22.14.0/node-v22.14.0-linux-x64.tar.xz && \
    tar -C /usr/local -xf node-v22.14.0-linux-x64.tar.xz && \
    rm node-v22.14.0-linux-x64.tar.xz && \
    mv /usr/local/node-v22.14.0-linux-x64 /usr/local/node
ENV PATH="${PATH}:/usr/local/node/bin"
#Install Go
ARG go_version=1.26.10
RUN curl -OL https://go.dev/dl/go${go_version}.linux-amd64.tar.gz && \
    tar -C /usr/local -xzf go${go_version}.linux-amd64.tar.gz && \
    rm go${go_version}.linux-amd64.tar.gz
ENV PATH="${PATH}:/usr/local/go/bin"
#Install Java
RUN curl -OL https://cdn.azul.com/zulu/bin/zulu21.50.19-ca-jdk21.0.11-linux_x64.tar.gz && \
    tar -C /usr/local -xzf zulu21.50.19-ca-jdk21.0.11-linux_x64.tar.gz && \
    rm zulu21.50.19-ca-jdk21.0.11-linux_x64.tar.gz && \
    mv /usr/local/zulu21.50.19-ca-jdk21.0.11-linux_x64 /usr/local/java
ENV PATH="${PATH}:/usr/local/java/bin"
#Install Gradle
RUN curl -OL https://services.gradle.org/distributions/gradle-8.14.3-bin.zip && \
    unzip gradle-8.14.3-bin.zip && \
    rm gradle-8.14.3-bin.zip && \
    mv gradle-8.14.3 /usr/local/gradle
ENV PATH="${PATH}:/usr/local/gradle/bin"
#Install GitHub CLI
RUN curl -OL https://github.com/cli/cli/releases/download/v2.31.0/gh_2.31.0_linux_amd64.tar.gz && \
    tar -xvf gh_2.31.0_linux_amd64.tar.gz && \
    rm gh_2.31.0_linux_amd64.tar.gz && \
    mv gh_2.31.0_linux_amd64/bin/gh /usr/local/bin
#Install GCloud CLI and Kubectl
RUN curl -OL https://dl.google.com/dl/cloudsdk/channels/rapid/downloads/google-cloud-sdk-471.0.0-linux-x86_64.tar.gz && \
    tar -xvf google-cloud-sdk-471.0.0-linux-x86_64.tar.gz && \
    rm google-cloud-sdk-471.0.0-linux-x86_64.tar.gz && \
    mv google-cloud-sdk /usr/local/google-cloud-sdk && \
    /usr/local/google-cloud-sdk/install.sh --quiet && \
    /usr/local/google-cloud-sdk/bin/gcloud components install gke-gcloud-auth-plugin && \
    #revert permission
    chown -R runner:runner /home/runner/.config
ENV USE_GKE_GCLOUD_AUTH_PLUGIN=True
ENV PATH="${PATH}:/usr/local/google-cloud-sdk/bin"
#Install Kubectl
RUN curl -OL https://dl.k8s.io/release/v1.28.1/bin/linux/amd64/kubectl && \
    chmod +x ./kubectl && \
    mv ./kubectl /usr/local/bin/kubectl
#Install Apache Maven
RUN curl -OL https://archive.apache.org/dist/maven/maven-3/3.9.4/binaries/apache-maven-3.9.4-bin.tar.gz && \
    tar -xvf apache-maven-3.9.4-bin.tar.gz && \
    rm apache-maven-3.9.4-bin.tar.gz && \
    mv apache-maven-3.9.4 /usr/local/maven
ENV PATH="${PATH}:/usr/local/maven/bin"
ENV MAVEN_HOME="/usr/local/maven"

# Pre-job policy guard script and ARC job-started.d drop-in wrapper used by
# release-runner-2404 when BEAM_ENABLE_RELEASE_JOB_GUARD=true is enabled.
# ARC's /usr/bin/startup.sh unconditionally exports
# ACTIONS_RUNNER_HOOK_JOB_STARTED=/etc/arc/hooks/job-started.sh, which runs all
# executable scripts under /etc/arc/hooks/job-started.d/.
COPY release-job-guard.sh /opt/beam/release-job-guard.sh
COPY release-job-guard-hook.sh /etc/arc/hooks/job-started.d/00-beam-release-job-guard
RUN chown root:root /opt/beam/release-job-guard.sh /etc/arc/hooks/job-started.d/00-beam-release-job-guard && \
    chmod 0755 /opt/beam/release-job-guard.sh /etc/arc/hooks/job-started.d/00-beam-release-job-guard

# Needed to transfer path addtitions to runner environment
RUN echo PATH=$PATH >> /runnertmp/.env
RUN echo USE_GKE_GCLOUD_AUTH_PLUGIN=$USE_GKE_GCLOUD_AUTH_PLUGIN >> /runnertmp/.env
USER runner

# Verify as the unprivileged runner user that ARC's startup.sh and job-started.sh
# still wire /etc/arc/hooks/job-started.d/* and that our drop-in guard allows
# valid release jobs, rejects disallowed jobs, and is a no-op on test pools.
RUN bash -euo pipefail -c '\
      test -f /usr/bin/startup.sh; \
      grep -Fq "ACTIONS_RUNNER_HOOK_JOB_STARTED=/etc/arc/hooks/job-started.sh" /usr/bin/startup.sh; \
      test -f /etc/arc/hooks/job-started.sh; \
      grep -q "/etc/arc/hooks/job-started\\.d/\\*" /etc/arc/hooks/job-started.sh; \
      out="$(env -i PATH="/usr/bin:/bin" RUNNER_STATUS_UPDATE_HOOK=false \
        BEAM_ENABLE_RELEASE_JOB_GUARD=true \
        GITHUB_RUN_ID=1 \
        GITHUB_REPOSITORY="apache/beam" \
        GITHUB_EVENT_NAME="workflow_dispatch" \
        GITHUB_REF="refs/heads/master" \
        GITHUB_WORKFLOW_REF="apache/beam/.github/workflows/build_wheels.yml@refs/heads/master" \
        bash /etc/arc/hooks/job-started.sh 2>&1)"; \
      printf "%s\n" "${out}" | grep -q "Release runner policy check passed:"; \
      deny_status=0; \
      deny_out="$(env -i PATH="/usr/bin:/bin" RUNNER_STATUS_UPDATE_HOOK=false \
        BEAM_ENABLE_RELEASE_JOB_GUARD=true \
        GITHUB_RUN_ID=1 \
        GITHUB_REPOSITORY="apache/beam" \
        GITHUB_EVENT_NAME="pull_request" \
        GITHUB_REF="refs/heads/master" \
        GITHUB_WORKFLOW_REF="apache/beam/.github/workflows/build_wheels.yml@refs/heads/master" \
        bash /etc/arc/hooks/job-started.sh 2>&1)" || deny_status=$?; \
      test "${deny_status}" -ne 0; \
      printf "%s\n" "${deny_out}" | grep -q "Release runner policy violation:"; \
      env -i PATH="/usr/bin:/bin" RUNNER_STATUS_UPDATE_HOOK=false \
        GITHUB_RUN_ID=1 \
        GITHUB_REPOSITORY="apache/beam" \
        GITHUB_EVENT_NAME="pull_request" \
        GITHUB_REF="refs/pull/1/merge" \
        GITHUB_WORKFLOW_REF="apache/beam/.github/workflows/beam_PostCommit_Java.yml@refs/pull/1/merge" \
        bash /etc/arc/hooks/job-started.sh >/dev/null \
    '
