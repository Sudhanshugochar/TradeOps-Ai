"""Shared defaults and helpers for the TradeOps DAGs (Airflow 3.x)."""
from datetime import timedelta

from airflow.providers.standard.operators.bash import BashOperator

PROJECT = "/opt/airflow/project"   # the repo is mounted here inside the Airflow container


def notify_failure(context) -> None:
    """Runs when a task has failed ALL its retries. Replace the print with Slack/email later."""
    ti = context.get("task_instance")
    dag_id = getattr(ti, "dag_id", "?")
    task_id = getattr(ti, "task_id", "?")
    print(f"[ALERT] {dag_id}.{task_id} failed after retries. Run: {context.get('run_id')}. "
          f"Exception: {context.get('exception')}")


DEFAULT_ARGS = {
    "owner": "tradeops",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,      # 2 min, then 4 min ...
    "max_retry_delay": timedelta(minutes=15),
    "on_failure_callback": notify_failure,
}


def project_task(task_id: str, command: str, timeout_minutes: int = 15, **kwargs) -> BashOperator:
    """Run a command from the project root. Every task has a hard timeout."""
    return BashOperator(
        task_id=task_id,
        bash_command=f"cd {PROJECT} && {command}",
        execution_timeout=timedelta(minutes=timeout_minutes),
        **kwargs,
    )
