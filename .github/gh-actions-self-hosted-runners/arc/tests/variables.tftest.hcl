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

mock_provider "google" {}
mock_provider "helm" {}
mock_provider "kubectl" {}
mock_provider "kubernetes" {}
mock_provider "github" {}

variables {
  project_id                        = "example-project"
  region                            = "us-central1"
  zone                              = "us-central1-b"
  environment                       = "test"
  ingress_domain                    = "example.invalid"
  organization                      = "apache"
  repository                        = "beam"
  github_app_id_secret_name         = "app-id"
  github_app_install_id_secret_name = "install-id"
  github_private_key_secret_name    = "pem-key"
  deploy_webhook                    = "false"
  service_account_id                = "example-runner-sa"

  main_runner = {
    name         = "main-runner"
    runner_image = "us-central1-docker.pkg.dev/example-project/repo/beam-arc-runner@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
  }

  additional_runner_pools = [
    {
      name                     = "release-runner"
      runner_image             = "registry.example.com:5000/repo/beam-arc-runner@sha256:fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210"
      enable_release_job_guard = true
    },
  ]
}

run "accepts_digest_pinned_images" {
  command = plan
}

run "rejects_unpinned_latest_images" {
  command = plan

  variables {
    main_runner = {
      name         = "main-runner"
      runner_image = "us-central1-docker.pkg.dev/example-project/repo/beam-arc-runner:latest"
    }
    additional_runner_pools = [
      {
        name         = "small-runner"
        runner_image = "us-central1-docker.pkg.dev/example-project/repo/beam-arc-runner:latest"
      },
    ]
  }

  expect_failures = [
    var.main_runner,
    var.additional_runner_pools,
  ]
}
