import logging
import os

import requests

logger = logging.getLogger(__name__)


def build_failure_payload(context: dict) -> dict:
    """Build a webhook-compatible failure alert payload from an Airflow context."""
    ti = context.get("task_instance")
    dag_id = getattr(ti, "dag_id", "unknown_dag")
    task_id = getattr(ti, "task_id", "unknown_task")
    run_id = context.get("run_id", "unknown_run")
    exc = context.get("exception")
    return {
        "text": (
            f"[Crypto Lakehouse] Airflow failure: "
            f"dag={dag_id} task={task_id} run={run_id} error={exc}"
        )
    }


def notify_failure(context: dict) -> None:
    """Send a JSON failure notification if ALERT_WEBHOOK_URL is configured."""
    webhook_url = os.getenv("ALERT_WEBHOOK_URL", "").strip()
    if not webhook_url:
        return
    payload = build_failure_payload(context)
    try:
        response = requests.post(webhook_url, json=payload, timeout=5)
        response.raise_for_status()
    except requests.RequestException as exc:
        # Log exception type only so secret webhook URL tokens never enter Airflow logs.
        logger.warning("Failed to deliver alert webhook (%s).", type(exc).__name__)
