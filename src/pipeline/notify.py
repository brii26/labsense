"""Tell Alertmanager which pipeline task failed, so the failure shows with the other alerts."""

import json
import urllib.request

from src.config import get_settings


def failure_alert(context: dict) -> list[dict]:
    """One Alertmanager alert naming the DAG, the failed task, the day and the error."""
    ti = context["task_instance"]
    return [
        {
            "labels": {
                "alertname": "PipelineTaskFailed",
                "alert_type": "pipeline_failure",
                "severity": "critical",
                "service": "labsense",
                "dag": ti.dag_id,
                "task": ti.task_id,
                "day": context["ds"],
            },
            "annotations": {
                "summary": f"Task {ti.task_id} of {ti.dag_id} failed for {context['ds']}",
                "error": str(context.get("exception")),
            },
        }
    ]


def notify_failure(context: dict, url: str | None = None) -> None:
    """Airflow `on_failure_callback`: post the alert to Alertmanager's v2 API."""
    base = url if url is not None else get_settings().alertmanager_url
    request = urllib.request.Request(
        f"{base}/api/v2/alerts",
        json.dumps(failure_alert(context)).encode(),
        {"Content-Type": "application/json"},
    )
    urllib.request.urlopen(request, timeout=10).close()
