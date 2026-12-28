"""Tell a Discord channel which pipeline task failed."""

import json
import urllib.request

from src.config import get_settings


def failure_message(context: dict) -> str:
    """One line naming the DAG, the failed task, the day and the error."""
    ti = context["task_instance"]
    return (
        f"Pipeline failure: task `{ti.task_id}` of `{ti.dag_id}` failed for {context['ds']}: "
        f"{context.get('exception')}"
    )


def notify_failure(context: dict, url: str | None = None) -> None:
    """Airflow `on_failure_callback`: post to the Discord webhook; with no URL, do nothing."""
    url = url if url is not None else get_settings().discord_webhook_url
    if not url:
        return
    body = json.dumps({"content": failure_message(context)}).encode()
    request = urllib.request.Request(
        url, body, {"Content-Type": "application/json", "User-Agent": "labsense-pipeline"}
    )
    urllib.request.urlopen(request, timeout=10).close()
