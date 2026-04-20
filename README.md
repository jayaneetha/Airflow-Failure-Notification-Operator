# Airflow Failure Notification Operator

Custom Airflow operator for run-scoped DAG failure notifications. It inspects the current DAG run, gathers failed task details, and sends an informed email through Airflow's built-in `EmailOperator`.

## Features

- Detects failed task instances for the current DAG run.
- Includes per-task failure context (state, retries, summary, log link when available).
- Adds direct DAG run navigation URL (`/dags/{dag_id}/grid?dag_run_id={run_id}`).
- Delegates email dispatch to `EmailOperator`.

## Requirements

- Python 3.11
- Apache Airflow 2.9

## Install (development)

```bash
export AIRFLOW_CONSTRAINTS_URL="https://raw.githubusercontent.com/apache/airflow/constraints-2.9.0/constraints-3.11.txt"
python -m pip install -e .[dev] --constraint "$AIRFLOW_CONSTRAINTS_URL"
```

## Commands

- Lint: `ruff check .`
- Test (full): `pytest`
- Test (single): `pytest tests/test_failure_notification_operator.py::test_failure_notification_operator_executes_email_operator`
- Build package: `python -m build`

## Usage example

```python
from airflow import DAG
from airflow.utils.dates import days_ago
from airflow_failure_notification import FailureNotificationOperator

with DAG(
    dag_id="example_failure_notifications",
    start_date=days_ago(1),
    schedule=None,
    catchup=False,
) as dag:
    notify_failure = FailureNotificationOperator(
        task_id="notify_failure",
        to=["alerts@example.com"],
        airflow_base_url="https://airflow.example.com",
    )
```

This operator is intended to run for failed DAG runs (for example in a failure handling path), where `dag_run` is available in task context.

## CI/CD

- `.github/workflows/ci.yml` runs lint, tests, and package build on pushes and pull requests.
- `.github/workflows/publish.yml` builds and uploads distribution artifacts on tag pushes (`v*`) and manual dispatch.

### Publish secrets

Configure these repository secrets before using publish workflow:

- `GITHUB_PACKAGES_PYPI_URL`: GitHub Packages Python repository URL.
- `GITHUB_PACKAGES_USERNAME`: Username for package upload authentication.
- `GITHUB_PACKAGES_TOKEN`: Token/password used by Twine upload.
