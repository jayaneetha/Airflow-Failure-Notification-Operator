from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import pytest
from airflow_failure_notification import failure_notification_operator as module_under_test
from airflow_failure_notification.failure_notification_operator import (
    FALLBACK_ERROR_SUMMARY,
    FailureNotificationOperator,
    build_dag_run_url,
    collect_failed_task_details,
    render_failure_email_html,
)


@dataclass
class _TaskInstanceStub:
    task_id: str
    state: str
    try_number: int | None = None
    max_tries: int | None = None
    error: str | None = None
    log_url: str | None = None


@dataclass
class _DagRunStub:
    dag_id: str
    run_id: str
    task_instances: list[_TaskInstanceStub]

    def get_task_instances(self) -> list[_TaskInstanceStub]:
        return self.task_instances


def test_build_dag_run_url_includes_dag_and_run_id() -> None:
    url = build_dag_run_url(
        "https://airflow.example.com",
        dag_id="example_dag",
        run_id="manual__2026-04-21T08:00:00+10:00",
    )
    assert url.startswith("https://airflow.example.com/dags/example_dag/grid?dag_run_id=")
    assert "manual__2026-04-21T08%3A00%3A00%2B10%3A00" in url


def test_collect_failed_task_details_uses_fallback_if_error_missing() -> None:
    details = collect_failed_task_details(
        [_TaskInstanceStub(task_id="task_a", state="failed", log_url="https://logs/task_a")]
    )
    assert len(details) == 1
    assert details[0].error_summary == FALLBACK_ERROR_SUMMARY
    assert details[0].log_url == "https://logs/task_a"


def test_render_failure_email_html_contains_required_sections() -> None:
    details = collect_failed_task_details(
        [
            _TaskInstanceStub(
                task_id="task_a",
                state="failed",
                try_number=2,
                max_tries=3,
                error="Boom",
                log_url="https://logs/task_a",
            )
        ]
    )
    html = render_failure_email_html(
        dag_id="example_dag",
        run_id="manual__run_1",
        run_url="https://airflow.example.com/dags/example_dag/grid?dag_run_id=manual__run_1",
        failed_tasks=details,
    )
    assert "DAG ID:" in html
    assert "Run ID:" in html
    assert "task_a" in html
    assert "Boom" in html
    assert "Open log" in html


def test_failure_notification_operator_executes_email_operator(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured: dict[str, Any] = {}

    class _EmailOperatorStub:
        def __init__(self, *, task_id: str, to: str, subject: str, html_content: str) -> None:
            captured["task_id"] = task_id
            captured["to"] = to
            captured["subject"] = subject
            captured["html_content"] = html_content

        def execute(self, context: dict[str, Any]) -> str:
            captured["context"] = context
            return "sent"

    monkeypatch.setattr(module_under_test, "EmailOperator", _EmailOperatorStub)

    dag_run = _DagRunStub(
        dag_id="example_dag",
        run_id="manual__run_1",
        task_instances=[
            _TaskInstanceStub(
                task_id="task_success",
                state="success",
                try_number=1,
                max_tries=1,
            ),
            _TaskInstanceStub(
                task_id="task_failed",
                state="failed",
                try_number=1,
                max_tries=2,
                error="ImportError: missing package",
                log_url="https://logs/task_failed",
            ),
        ],
    )

    operator = FailureNotificationOperator(
        task_id="notify_failure",
        to="alerts@example.com",
        airflow_base_url="https://airflow.example.com",
    )

    result = operator.execute(context={"dag_run": dag_run})

    assert result == "sent"
    assert captured["task_id"] == "notify_failure__email"
    assert captured["to"] == "alerts@example.com"
    assert "[Airflow] DAG run failed: example_dag (manual__run_1)" == captured["subject"]
    assert "task_failed" in captured["html_content"]
    assert "task_success" not in captured["html_content"]


def test_failure_notification_operator_requires_dag_run() -> None:
    operator = FailureNotificationOperator(
        task_id="notify_failure",
        to="alerts@example.com",
    )
    with pytest.raises(ValueError, match="requires 'dag_run'"):
        operator.execute(context={})
