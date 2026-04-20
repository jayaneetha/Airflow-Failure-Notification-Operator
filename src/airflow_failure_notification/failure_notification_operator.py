"""Operator and helpers for DAG-run failure notification emails."""

from __future__ import annotations

from dataclasses import dataclass
from html import escape
from typing import Any, Iterable, Sequence
from urllib.parse import quote

from airflow.models import BaseOperator
from airflow.operators.email import EmailOperator

FALLBACK_ERROR_SUMMARY = (
    "Failure details unavailable in metadata. Check task logs for full traceback."
)


@dataclass(frozen=True)
class FailedTaskDetail:
    """Normalized detail model used for notification rendering."""

    task_id: str
    state: str
    try_number: int | None
    max_tries: int | None
    error_summary: str
    log_url: str | None


def _truncate(text: str, limit: int) -> str:
    if len(text) <= limit:
        return text
    return f"{text[: max(0, limit - 3)]}..."


def _extract_error_summary(task_instance: Any, max_error_chars: int) -> str:
    candidates = (
        getattr(task_instance, "error", None),
        getattr(task_instance, "error_summary", None),
        getattr(task_instance, "exception", None),
        getattr(task_instance, "note", None),
    )
    for candidate in candidates:
        if candidate:
            return _truncate(str(candidate).strip(), max_error_chars)
    return FALLBACK_ERROR_SUMMARY


def build_dag_run_url(base_url: str | None, dag_id: str, run_id: str) -> str:
    """Build a direct URL to Airflow grid view for the specific DAG run."""

    clean_base = (base_url or "").rstrip("/")
    encoded_dag_id = quote(dag_id, safe="")
    encoded_run_id = quote(run_id, safe="")
    path = f"/dags/{encoded_dag_id}/grid?dag_run_id={encoded_run_id}"
    if clean_base:
        return f"{clean_base}{path}"
    return path


def collect_failed_task_details(
    task_instances: Iterable[Any], max_error_chars: int = 500
) -> list[FailedTaskDetail]:
    """Normalize failed task metadata for notification rendering."""

    details: list[FailedTaskDetail] = []
    for task_instance in task_instances:
        details.append(
            FailedTaskDetail(
                task_id=str(getattr(task_instance, "task_id", "unknown_task")),
                state=str(getattr(task_instance, "state", "unknown")),
                try_number=getattr(task_instance, "try_number", None),
                max_tries=getattr(task_instance, "max_tries", None),
                error_summary=_extract_error_summary(task_instance, max_error_chars),
                log_url=getattr(task_instance, "log_url", None),
            )
        )
    return details


def render_failure_email_html(
    dag_id: str, run_id: str, run_url: str, failed_tasks: Sequence[FailedTaskDetail]
) -> str:
    """Render HTML notification content for DAG run failures."""

    header = (
        "<h2>Airflow DAG Run Failure Notification</h2>"
        f"<p><strong>DAG ID:</strong> {escape(dag_id)}<br>"
        f"<strong>Run ID:</strong> {escape(run_id)}<br>"
        f"<strong>Run URL:</strong> <a href=\"{escape(run_url)}\">{escape(run_url)}</a></p>"
    )

    if not failed_tasks:
        return (
            f"{header}<p>No failed tasks were found for this run at notification time.</p>"
        )

    rows: list[str] = []
    for task in failed_tasks:
        retries = (
            f"{task.try_number}/{task.max_tries}"
            if task.try_number is not None and task.max_tries is not None
            else "n/a"
        )
        log_link = (
            f"<a href=\"{escape(task.log_url)}\">Open log</a>"
            if task.log_url
            else "Log URL unavailable"
        )
        rows.append(
            "<tr>"
            f"<td>{escape(task.task_id)}</td>"
            f"<td>{escape(task.state)}</td>"
            f"<td>{escape(retries)}</td>"
            f"<td>{escape(task.error_summary)}</td>"
            f"<td>{log_link}</td>"
            "</tr>"
        )

    table = (
        "<table border=\"1\" cellpadding=\"6\" cellspacing=\"0\">"
        "<thead><tr>"
        "<th>Task ID</th><th>State</th><th>Retries</th><th>Error Summary</th><th>Log</th>"
        "</tr></thead>"
        f"<tbody>{''.join(rows)}</tbody></table>"
    )
    return f"{header}{table}"


class FailureNotificationOperator(BaseOperator):
    """Sends a failure-summary email for the current DAG run."""

    template_fields: Sequence[str] = ("to", "subject")

    def __init__(
        self,
        *,
        to: str | Sequence[str],
        airflow_base_url: str | None = None,
        subject: str | None = None,
        max_error_chars: int = 500,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.to = to
        self.airflow_base_url = airflow_base_url
        self.subject = subject
        self.max_error_chars = max_error_chars

    def execute(self, context: dict[str, Any]) -> Any:
        dag_run = context.get("dag_run")
        if dag_run is None:
            raise ValueError("FailureNotificationOperator requires 'dag_run' in context.")

        task_instances = dag_run.get_task_instances()
        failed_instances = [
            task_instance
            for task_instance in task_instances
            if str(getattr(task_instance, "state", "")).lower() == "failed"
        ]

        failed_task_details = collect_failed_task_details(
            failed_instances, max_error_chars=self.max_error_chars
        )
        run_url = build_dag_run_url(
            self.airflow_base_url, dag_id=dag_run.dag_id, run_id=dag_run.run_id
        )
        html_content = render_failure_email_html(
            dag_id=dag_run.dag_id,
            run_id=dag_run.run_id,
            run_url=run_url,
            failed_tasks=failed_task_details,
        )
        subject = self.subject or f"[Airflow] DAG run failed: {dag_run.dag_id} ({dag_run.run_id})"
        email_task = EmailOperator(
            task_id=f"{self.task_id}__email",
            to=self.to,
            subject=subject,
            html_content=html_content,
        )
        return email_task.execute(context=context)
