<!--
    Licensed to the Apache Software Foundation (ASF) under one
    or more contributor license agreements.  See the NOTICE file
    distributed with this work for additional information
    regarding copyright ownership.  The ASF licenses this file
    to you under the Apache License, Version 2.0 (the
    "License"); you may not use this file except in compliance
    with the License.  You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

    Unless required by applicable law or agreed to in writing,
    software distributed under the License is distributed on an
    "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
    KIND, either express or implied.  See the License for the
    specific language governing permissions and limitations
    under the License.
-->

# Infrastructure rules enforcement

This module is used to check that the infrastructure rules are being followed and supports optional notifications for compliance violations.

The enforcement tools support multiple notification methods:
- **GitHub Issues**: Automatically create GitHub issues with detailed compliance reports
- **Email Notifications**: Send email alerts via SMTP for compliance violations
- **Console Output**: Print detailed reports to console for manual review

## IAM Policies

The enforcement is done by validating the IAM policies against the defined policies.
The tool monitors and enforces compliance for user permissions, service account roles, and group memberships across your GCP project.

### Usage

You can specify the action either through the configuration file (`config.yml`) or via command-line arguments:

```bash
# Check compliance and report issues (default)
python iam.py --action check

# Create/update GitHub issue and send email if compliance violations are found
python iam.py --action announce

# Print announcement details for testing purposes (no actual issue created)
python iam.py --action print

# Generate new compliance file based on current IAM policy
python iam.py --action generate
```

### Actions

- **check**: Validates IAM policies against defined policies and reports any differences (default behavior)
- **announce**: Creates or updates a GitHub issue and sends an email notification when IAM policies differ from the defined ones. If no open issue exists, creates a new one; if an open issue exists, updates the issue body with current violations
- **print**: Prints announcement details for testing purposes without creating actual GitHub issues or sending emails
- **generate**: Updates the compliance file to match the current GCP IAM policy, creating a new baseline from existing permissions

### Features

The IAM Policy enforcement tool provides the following capabilities:

- **Comprehensive Policy Export**: Automatically exports all IAM bindings and roles from the GCP project
- **Member Type Recognition**: Handles users, service accounts, and groups with proper parsing and identification
- **Permission Comparison**: Detailed comparison between expected and actual permissions for each user
- **Conditional Role Filtering**: Automatically excludes conditional roles (roles with conditions) from compliance checks
- **Sorted Output**: Provides consistent, sorted output for easy comparison and review
- **Detailed Reporting**: Comprehensive reporting of permission differences with clear before/after comparisons
- **GitHub Integration**: Automatic issue creation with detailed compliance violation reports
- **Email Notifications**: Optional email notifications for compliance issues via SMTP
- **Issue Management**: Smart issue handling - creates new issues when none exist, updates existing open issues with current violations
- **Testing Support**: Print action allows testing notification content without actually sending

### Configuration

The `config.yml` file supports the following parameters for IAM policies:

- `project_id`: GCP project ID to check (default: `apache-beam-testing`)
- `users_file`: Path to the YAML file containing expected IAM policies (default: `../iam/users.yml`)
- `excluded_users`: Optional list of email addresses excluded from `users.yml` compliance checks (for example, service accounts managed in dedicated Terraform files such as `../iam/runner_service_accounts.tf`)
- `action`: Default action to perform (`check`, `announce`, `print`, or `generate`)
- `logging`: Logging configuration (level and format)

### Environment Variables (for announce action)

When using the `announce` action, the following environment variables are required:

- `GITHUB_TOKEN`: GitHub personal access token for creating issues
- `GITHUB_REPOSITORY`: Repository in format `owner/repo` (default: `apache/beam`)
- `SMTP_SERVER`: SMTP server for email notifications
- `SMTP_PORT`: SMTP port (`sending.py` uses `smtplib.SMTP_SSL`, so set an implicit-TLS port such as `465` rather than the `587` fallback)
- `EMAIL_ADDRESS`: Email address for sending notifications
- `EMAIL_PASSWORD`: Email password for authentication
- `EMAIL_RECIPIENT`: Email address to receive notifications

### IAM Policy File Format

The IAM policy file should follow this YAML structure:

```yaml
- username: john.doe
  email: john.doe@example.com
  permissions:
    - role: roles/viewer
    - role: roles/storage.objectViewer
- username: service-account-name
  email: service-account-name@project-id.iam.gserviceaccount.com
  permissions:
    - role: roles/compute.instanceAdmin
    - role: roles/iam.serviceAccountUser
```

Each user entry includes:
- `username`: The derived username (typically the part before @ in email addresses)
- `email`: The full email address of the user or service account
- `permissions`: List of IAM roles assigned to this member
  - `role`: The full GCP IAM role name (e.g., `roles/viewer`, `roles/editor`)

### Compliance Checking Process

1. **Policy Extraction**: Retrieves current IAM policy from the GCP project
2. **Member Parsing**: Parses all IAM members and extracts usernames, emails, and types
3. **Role Processing**: Processes all roles while filtering out conditional bindings
4. **Comparison**: Compares current permissions with expected permissions from the policy file
5. **Reporting**: Generates detailed reports of any discrepancies found
6. **Notification**: Sends notifications via GitHub issues and/or email when using announce action

The `print` action can be used for testing notification content without actually creating GitHub issues or sending emails.

Command-line arguments take precedence over configuration file settings.

### Running Unit Tests

Install dependencies and run the unit tests from `infra/enforcement`:

```bash
pip install -r requirements.txt
python -m unittest discover -p 'test_*.py'
```

## Manual Execution

The enforcement scripts are intended to be run manually by a project administrator with appropriate GCP IAM read permissions rather than from an automated GitHub Actions workflow. This avoids granting shared CI runners project-wide IAM policy read access (such as `resourcemanager.projects.getIamPolicy`), matching how `infra/iam/` Terraform applies are run manually.

First, authenticate with `gcloud auth application-default login` (and run `gcloud auth application-default set-quota-project apache-beam-testing` if no default `gcloud` project is configured or your active project does not have `cloudresourcemanager.googleapis.com` enabled) and install dependencies from this directory:

```bash
cd infra/enforcement
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

Then run a local check (read-only) or print a formatted report without creating GitHub issues or sending emails:

```bash
python iam.py --action check
python iam.py --action print
```

To create/update GitHub issues and send email alerts using `--action announce`, export `GITHUB_TOKEN`, `GITHUB_REPOSITORY`, `SMTP_SERVER`, `SMTP_PORT`, `EMAIL_ADDRESS`, `EMAIL_PASSWORD`, and `EMAIL_RECIPIENT`. Note that `sending.py` connects with `smtplib.SMTP_SSL` (implicit TLS), so explicitly set `SMTP_PORT=465` (e.g., for `smtp.gmail.com`) rather than relying on the `587` default, and note that `config.yml` defaults `action` to `check` (still pass `--action` explicitly to be sure).
