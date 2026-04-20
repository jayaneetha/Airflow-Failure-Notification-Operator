# Copilot Instructions for this Repository

## Build, test, and lint commands

Use Airflow constraints when installing dependencies to avoid resolver breakage:

```bash
export AIRFLOW_CONSTRAINTS_URL="https://raw.githubusercontent.com/apache/airflow/constraints-2.9.0/constraints-3.11.txt"
python -m pip install -e .[dev] --constraint "$AIRFLOW_CONSTRAINTS_URL"
```

Core commands:

- **Lint:** `ruff check .`
- **Test (full):** `pytest`
- **Test (single):** `pytest tests/test_failure_notification_operator.py::test_failure_notification_operator_executes_email_operator`
- **Build package:** `python -m build`

## High-level architecture

The package provides a custom operator that orchestrates failure reporting for the current DAG run, while email delivery is delegated to Airflow's built-in `EmailOperator`.

Main flow (`src/airflow_failure_notification/failure_notification_operator.py`):
1. Read `dag_run` from task context.
2. Fetch task instances for that run and filter to failed ones.
3. Build structured failure details (task id, state, retries, error summary, log link).
4. Construct a direct Airflow run URL (`/dags/{dag_id}/grid?dag_run_id={run_id}`).
5. Render email HTML from collected details.
6. Instantiate and execute `EmailOperator` with the rendered content.

## Key conventions

- Keep the custom operator focused on run-scoped data collection + rendering; do not move sending logic out of `EmailOperator`.
- Preserve helper separation:
  - `build_dag_run_url(...)` for URL generation
  - `collect_failed_task_details(...)` for run introspection
  - `render_failure_email_html(...)` for presentation
- Always include run navigation context (DAG ID + Run ID + URL) in notification output.
- If explicit exception text is unavailable from metadata, preserve the fallback summary directing users to task logs (do not silently drop failure context).
- CI/CD expectations:
  - `ci.yml` runs lint, tests, and package build on pushes/PRs.
  - `publish.yml` builds and uploads distribution artifacts using `twine` and repository URL from `GITHUB_PACKAGES_PYPI_URL` secret.
