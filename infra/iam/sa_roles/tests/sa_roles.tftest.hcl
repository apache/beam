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

run "canonical_project_reads_and_caps_users_yml" {
  command = plan

  variables {
    project_id = "apache-beam-testing"
    service_accounts = {
      playground = {
        account_id    = "prod-playground-sa"
        default_roles = ["roles/datastore.viewer", "roles/viewer"]
      }
      full_email_owner_excluded = {
        account_id    = "prod-playground-sa@apache-beam-testing.iam.gserviceaccount.com"
        default_roles = ["roles/owner", "roles/artifactregistry.reader"]
      }
      human_user_ignored = {
        account_id    = "dannymccormick@google.com"
        default_roles = ["roles/bigquery.dataOwner"]
      }
      retired = {
        account_id    = "does-not-exist-in-users-yml"
        default_roles = ["roles/editor"]
      }
    }
  }

  assert {
    condition     = output.roles["playground"] == toset(["roles/datastore.viewer"])
    error_message = "Canonical lookup must intersect users.yml with default_roles (dropping roles absent from users.yml and capping extra roles)."
  }

  assert {
    condition     = output.roles["full_email_owner_excluded"] == toset(["roles/artifactregistry.reader"])
    error_message = "Full-email account_id lookup must resolve and exclude roles/owner."
  }

  assert {
    condition     = length(output.roles["human_user_ignored"]) == 0
    error_message = "Non-serviceAccount principals from users.yml must not be resolved."
  }

  assert {
    condition     = length(output.roles["retired"]) == 0
    error_message = "Service accounts absent from infra/iam/users.yml must resolve to an empty set on apache-beam-testing."
  }
}

run "external_project_uses_default_roles" {
  command = plan

  variables {
    project_id = "custom-external-project"
    service_accounts = {
      playground = {
        account_id    = "prod-playground-sa"
        default_roles = ["roles/datastore.viewer", "roles/artifactregistry.reader"]
      }
    }
  }

  assert {
    condition     = output.roles["playground"] == toset(["roles/datastore.viewer", "roles/artifactregistry.reader"])
    error_message = "Non-canonical projects must fall back directly to default_roles."
  }
}
