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

# GCP Security Analyzer

This document describes the implementation of a security analyzer for Google Cloud Platform (GCP) resources. The analyzer is designed to enhance security monitoring within our GCP environment by capturing critical events and generating alerts for specific security-sensitive actions.

## How It Works

1.  **Log Sinks**: The system uses [GCP Log Sinks](https://cloud.google.com/logging/docs/export/configure_export_v2) to capture specific security-related log entries. These sinks are configured to filter for events like IAM policy changes or service account key creation.
2.  **Log Storage**: The filtered logs are routed to a dedicated Google Cloud Storage (GCS) bucket for persistence and analysis.
3.  **Report Generation**: A project administrator runs the `log_analyzer.py` script locally on demand.
4.  **Email Alerts**: The script analyzes the logs from the past week, compiles a summary of security events, and sends a report to a configured email address.

## Configuration

The behavior of the log analyzer is controlled by a `config.yml` file. Here’s an overview of the configuration options:

-   `project_id`: The GCP project ID where the resources are located.
-   `bucket_name`: The name of the GCS bucket where logs will be stored.
-   `logging`: Configures the logging level and format for the script.
-   `sinks`: A list of log sinks to be created. Each sink has the following properties:
    -   `name`: A unique name for the sink.
    -   `description`: A brief description of what the sink monitors.
    -   `filter_methods`: A list of GCP API methods to include in the filter (e.g., `SetIamPolicy`).
    -   `excluded_principals`: A list of service accounts or user emails to exclude from monitoring, such as CI/CD service accounts.

### Example Configuration (`config.yml`)

```yaml
project_id: your-gcp-project-id
bucket_name: your-log-storage-bucket

sinks:
  - name: iam-policy-changes
    description: Monitors changes to IAM policies.
    filter_methods:
      - "SetIamPolicy"
    excluded_principals:
      - "ci-cd-account@your-project.iam.gserviceaccount.com"
```

## Usage

The `log_analyzer.py` script is intended to be run manually by a project administrator with appropriate GCP credentials (it is not run from automated CI workflows, avoiding granting shared CI runners write access to the security logging bucket or log sinks).

First, authenticate with `gcloud auth application-default login` and install dependencies from this directory:

```bash
pip install -r requirements.txt
```

The script provides two main commands for managing the security analyzer.

### Initializing Sinks

To create or update the log sinks in GCP based on your `config.yml` file, run the following command:

```bash
python log_analyzer.py --config config.yml initialize
```

This command ensures that the log sinks are correctly configured to capture the desired security events. Because `config.yml` is no longer synced automatically on push, a project administrator must re-run `initialize` after updating `config.yml` for sink changes to take effect in GCP (note: `initialize` creates new sinks and updates `filter_methods`/`excluded_principals` on existing ones; it does not delete removed sinks or change an existing sink's destination/description).

### Generating Weekly Reports

To generate the weekly security report locally without sending email, run this command:

```bash
python log_analyzer.py --config config.yml generate-report --dry-run
```

To email the report instead of logging it locally, omit `--dry-run` and set all five of the following environment variables (matching `LogAnalyzer.send_email()`):

- `SMTP_SERVER`: SMTP hostname (for example, `smtp.gmail.com`).
- `SMTP_PORT`: SMTP-over-SSL port (for example, `465`, since the script connects using `smtplib.SMTP_SSL`).
- `EMAIL_ADDRESS`: Sender email address used for SMTP login.
- `EMAIL_PASSWORD`: Password or app password for `EMAIL_ADDRESS`.
- `EMAIL_RECIPIENT`: Recipient email address for the report.

If any of these variables is unset, omitting `--dry-run` logs a warning and prints the report to stdout without sending email.



