import logging
from airflow.models import Variable
from airflow.utils.email import send_email

log = logging.getLogger(__name__)


def _alert_emails() -> list[str]:
    raw = Variable.get("alert_email", default_var="")
    return [e.strip() for e in raw.split(",") if e.strip()]


# Failure callback

def on_failure_callback(context: dict) -> None:
    """
    Fires on any task failure.
    Attach to default_args so every task inherits it automatically.
    """
    dag_id  = context["dag"].dag_id
    task_id = context["task_instance"].task_id
    run_id  = context["run_id"]
    log_url = context["task_instance"].log_url
    exc     = context.get("exception", "unknown error")
    ts      = context["ts"]

    emails = _alert_emails()
    if not emails:
        log.warning("alert_email Airflow Variable not set — skipping failure email")
        return

    html = f"""
    <html><body style="font-family:sans-serif;color:#222">
    <h2 style="color:#c0392b">&#10060; BeejanRide pipeline failure</h2>
    <table cellpadding="8" cellspacing="0"
           style="border-collapse:collapse;width:100%;max-width:600px">
      <tr style="background:#f9f9f9">
        <td style="font-weight:bold;width:140px">DAG</td>
        <td>{dag_id}</td>
      </tr>
      <tr>
        <td style="font-weight:bold">Task</td>
        <td>{task_id}</td>
      </tr>
      <tr style="background:#f9f9f9">
        <td style="font-weight:bold">Run ID</td>
        <td>{run_id}</td>
      </tr>
      <tr>
        <td style="font-weight:bold">Timestamp</td>
        <td>{ts}</td>
      </tr>
      <tr style="background:#fdecea">
        <td style="font-weight:bold">Error</td>
        <td><code>{str(exc)[:500]}</code></td>
      </tr>
    </table>
    <p style="margin-top:16px">
      <a href="{log_url}"
         style="background:#c0392b;color:#fff;padding:8px 16px;
                border-radius:4px;text-decoration:none">
        View task logs
      </a>
    </p>
    </body></html>
    """

    send_email(
        to=emails,
        subject=f"[BeejanRide] FAILURE — {dag_id} / {task_id}",
        html_content=html,
    )


# ---------------------------------------------------------------------------
# Success callback
# ---------------------------------------------------------------------------

def on_success_callback(context: dict, **kwargs) -> None:
    """
    Fires when the full DAG run completes successfully.
    Attach to the DAG itself (on_success_callback=on_success_callback).
    """
    dag_id = context["dag"].dag_id
    run_id = context["run_id"]
    ts     = context["ts"]

    emails = _alert_emails()
    if not emails:
        log.warning("alert_email Airflow Variable not set — skipping success email")
        return

    html = f"""
    <html><body style="font-family:sans-serif;color:#222">
    <h2 style="color:#27ae60">&#10003; BeejanRide pipeline succeeded</h2>
    <table cellpadding="8" cellspacing="0"
           style="border-collapse:collapse;width:100%;max-width:600px">
      <tr style="background:#f9f9f9">
        <td style="font-weight:bold;width:140px">DAG</td>
        <td>{dag_id}</td>
      </tr>
      <tr>
        <td style="font-weight:bold">Run ID</td>
        <td>{run_id}</td>
      </tr>
      <tr style="background:#f9f9f9">
        <td style="font-weight:bold">Completed at</td>
        <td>{ts}</td>
      </tr>
    </table>
    <p style="color:#555;margin-top:12px">
      All ingestion, transformation, and tests passed.
    </p>
    </body></html>
    """

    send_email(
        to=emails,
        subject=f"[BeejanRide] SUCCESS — {dag_id}",
        html_content=html,
    )