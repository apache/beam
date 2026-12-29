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
    name            = "main-runner"
    machine_type    = "e2-standard-16"
    min_node_count  = 1
    max_node_count  = 2
    min_replicas    = 1
    max_replicas    = 2
    webhook_scaling = false
    runner_image    = "us-central1-docker.pkg.dev/example-project/repo/beam-arc-runner@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
  }

  additional_runner_pools = [
    {
      name                     = "release-runner"
      runner_image             = "registry.example.com:5000/repo/beam-arc-runner@sha256:fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210"
      enable_release_job_guard = true
    },
  ]
}

run "valid_pinned_digests_and_registry_port" {
  command = plan
}

run "reject_main_null" {
  command = plan
  variables {
    main_runner = {
      name         = "main-runner"
      runner_image = null
    }
  }
  expect_failures = [var.main_runner]
}

run "reject_main_latest" {
  command = plan
  variables {
    main_runner = {
      name         = "main-runner"
      runner_image = "us-central1-docker.pkg.dev/example-project/repo/beam-arc-runner:latest"
    }
  }
  expect_failures = [var.main_runner]
}

run "reject_main_mutable_tag" {
  command = plan
  variables {
    main_runner = {
      name         = "main-runner"
      runner_image = "us-central1-docker.pkg.dev/example-project/repo/beam-arc-runner:ubuntu-24.04"
    }
  }
  expect_failures = [var.main_runner]
}

run "reject_main_tag_and_digest" {
  command = plan
  variables {
    main_runner = {
      name         = "main-runner"
      runner_image = "us-central1-docker.pkg.dev/example-project/repo/beam-arc-runner:latest@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
    }
  }
  expect_failures = [var.main_runner]
}

run "reject_main_multiple_at_signs" {
  command = plan
  variables {
    main_runner = {
      name         = "main-runner"
      runner_image = "foo@bar@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
    }
  }
  expect_failures = [var.main_runner]
}

run "reject_main_leading_newline" {
  command = plan
  variables {
    main_runner = {
      name         = "main-runner"
      runner_image = "\nus-central1-docker.pkg.dev/example-project/repo/beam-arc-runner@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
    }
  }
  expect_failures = [var.main_runner]
}

run "reject_main_trailing_space" {
  command = plan
  variables {
    main_runner = {
      name         = "main-runner"
      runner_image = "us-central1-docker.pkg.dev/example-project/repo/beam-arc-runner@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef "
    }
  }
  expect_failures = [var.main_runner]
}

run "reject_additional_null_guard_false" {
  command = plan
  variables {
    additional_runner_pools = [
      {
        name                     = "test-runner"
        runner_image             = null
        enable_release_job_guard = false
      },
    ]
  }
  expect_failures = [var.additional_runner_pools]
}

run "reject_additional_null_guard_true" {
  command = plan
  variables {
    additional_runner_pools = [
      {
        name                     = "release-runner"
        runner_image             = null
        enable_release_job_guard = true
      },
    ]
  }
  expect_failures = [var.additional_runner_pools]
}

run "reject_additional_latest" {
  command = plan
  variables {
    additional_runner_pools = [
      {
        name         = "test-runner"
        runner_image = "us-central1-docker.pkg.dev/example-project/repo/beam-arc-runner:latest"
      },
    ]
  }
  expect_failures = [var.additional_runner_pools]
}

run "reject_additional_tag_and_digest" {
  command = plan
  variables {
    additional_runner_pools = [
      {
        name         = "test-runner"
        runner_image = "registry.example.com:5000/repo/beam-arc-runner:v1@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
      },
    ]
  }
  expect_failures = [var.additional_runner_pools]
}

run "reject_guard_with_upstream_ghcr_image" {
  command = plan
  variables {
    additional_runner_pools = [
      {
        name                     = "release-runner"
        runner_image             = "ghcr.io/actions-runner-controller/actions-runner-controller/actions-runner@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
        enable_release_job_guard = true
      },
    ]
  }
  expect_failures = [var.additional_runner_pools]
}

run "allow_upstream_ghcr_image_without_guard" {
  command = plan
  variables {
    additional_runner_pools = [
      {
        name                     = "test-runner"
        runner_image             = "ghcr.io/actions-runner-controller/actions-runner-controller/actions-runner@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
        enable_release_job_guard = false
      },
    ]
  }
}

run "reject_main_empty_tag" {
  command = plan
  variables {
    main_runner = {
      name         = "main-runner"
      runner_image = "us-central1-docker.pkg.dev/example-project/repo/beam-arc-runner:@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
    }
  }
  expect_failures = [var.main_runner]
}

run "reject_main_trailing_slash" {
  command = plan
  variables {
    main_runner = {
      name         = "main-runner"
      runner_image = "us-central1-docker.pkg.dev/example-project/repo/@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
    }
  }
  expect_failures = [var.main_runner]
}

run "reject_main_short_digest" {
  command = plan
  variables {
    main_runner = {
      name         = "main-runner"
      runner_image = "us-central1-docker.pkg.dev/example-project/repo/beam-arc-runner@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcde"
    }
  }
  expect_failures = [var.main_runner]
}

run "reject_main_uppercase_digest" {
  command = plan
  variables {
    main_runner = {
      name         = "main-runner"
      runner_image = "us-central1-docker.pkg.dev/example-project/repo/beam-arc-runner@sha256:0123456789ABCDEF0123456789abcdef0123456789abcdef0123456789abcdef"
    }
  }
  expect_failures = [var.main_runner]
}

run "reject_additional_multi_pool_one_invalid_image" {
  command = plan
  variables {
    additional_runner_pools = [
      {
        name         = "valid-runner"
        runner_image = "us-central1-docker.pkg.dev/example-project/repo/beam-arc-runner@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
      },
      {
        name         = "invalid-runner"
        runner_image = "us-central1-docker.pkg.dev/example-project/repo/beam-arc-runner:@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
      },
    ]
  }
  expect_failures = [var.additional_runner_pools]
}

run "reject_additional_multi_pool_one_invalid_guard" {
  command = plan
  variables {
    additional_runner_pools = [
      {
        name                     = "valid-release"
        runner_image             = "us-central1-docker.pkg.dev/example-project/repo/beam-arc-runner@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
        enable_release_job_guard = true
      },
      {
        name                     = "invalid-release"
        runner_image             = "ghcr.io/actions-runner-controller/actions-runner-controller/actions-runner@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
        enable_release_job_guard = true
      },
    ]
  }
  expect_failures = [var.additional_runner_pools]
}

run "reject_additional_whitespace_and_multiple_at" {
  command = plan
  variables {
    additional_runner_pools = [
      {
        name         = "space-runner"
        runner_image = " us-central1-docker.pkg.dev/example-project/repo/beam-arc-runner@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
      },
      {
        name         = "at-runner"
        runner_image = "foo@bar@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
      },
    ]
  }
  expect_failures = [var.additional_runner_pools]
}
