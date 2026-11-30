"""Offline coverage for daily backup alerts and log redaction."""

from datetime import datetime, timezone
from unittest.mock import Mock
from zoneinfo import ZoneInfo

import pytest
from botocore.exceptions import ClientError

import aws_backup_monitor as monitor


NOW = datetime(2026, 11, 29, 8, tzinfo=ZoneInfo("Asia/Jerusalem"))
STREAM = "ecs/bernoulli-backup-container/test-task"
CREATED = int(NOW.replace(hour=5).timestamp() * 1000)


def summary_messages(uploaded=0, failed=0):
    return [
        "Starting OneDrive/SharePoint Backup", "Summary:",
        "   Total jobs: 2", f"   Successful: {2 - failed}",
        f"   Failed: {failed}", f"   Files uploaded: {uploaded}",
        "   Data transferred: 0.0 B",
    ]


def clients(
    messages, active=False, empty_first_page=False, created=CREATED,
    stopped_task=None,
):
    logs = Mock()
    pages = [{"events": [
        {"logStreamName": STREAM, "message": message}
        for message in messages
    ]}]
    if empty_first_page:
        pages.insert(0, {"events": []})
    logs.get_paginator.return_value.paginate.return_value = pages
    logs.describe_log_streams.return_value = {
        "logStreams": [{
            "logStreamName": STREAM, "creationTime": created,
        }],
    }
    logs.get_log_events.return_value = {
        "events": [{"message": message} for message in messages[-5:]],
    }
    ecs = Mock()

    def task_pages(**kwargs):
        include = (
            active and kwargs["desiredStatus"] == "RUNNING"
        ) or (
            stopped_task is not None and kwargs["desiredStatus"] == "STOPPED"
        )
        return [{"taskArns": ["arn:task/test-task"] if include else []}]

    ecs.get_paginator.return_value.paginate.side_effect = task_pages
    ecs.describe_tasks.return_value = {
        "tasks": [stopped_task or {
            "taskArn": "arn:task/test-task", "lastStatus": "RUNNING",
        }],
        "failures": [],
    }
    return logs, ecs


def assess(logs, ecs):
    return monitor.assess_backup(
        logs, ecs, NOW, cluster="bernoulli-cluster",
        family="bernoulli-backup-task", log_group="/ecs/bernoulli-backup",
        container="bernoulli-backup-container", region="us-east-1",
    )


@pytest.mark.parametrize("uploaded", [0, 23])
def test_complete_backup_is_success_without_retained_ecs_task(uploaded):
    logs, ecs = clients(summary_messages(uploaded))

    result = assess(logs, ecs)

    assert result.severity == "ok"
    assert result.runs_checked == 1
    assert result.files_uploaded == uploaded


def test_missing_daily_run_warns_instead_of_assuming_success():
    logs, ecs = clients([])

    result = assess(logs, ecs)

    assert result.severity == "warning"
    assert any("No backup run" in detail for detail in result.details)


@pytest.mark.parametrize("printed_results", [False, True])
def test_running_task_warns_even_if_it_printed_a_success_summary(
    printed_results,
):
    messages = summary_messages() if printed_results else ["Starting backup"]
    logs, ecs = clients(messages, active=True)

    assert assess(logs, ecs).severity == "warning"


def test_failed_job_sends_error_evidence_even_without_error_level_log():
    logs, ecs = clients(summary_messages(failed=1))

    result = assess(logs, ecs)

    assert result.severity == "error"
    assert result.log_excerpt
    assert result.log_links


def test_logged_error_is_not_hidden_by_a_success_summary():
    error = (
        "2026-11-29 03:00:00 - onedrive_backup - ERROR - "
        "Upload failed: https://storage.example/file?token=private"
    )
    logs, ecs = clients([error, *summary_messages()])

    result = assess(logs, ecs)

    assert result.severity == "error"
    assert "Upload failed" in result.log_excerpt[0]
    assert "token=private" not in "\n".join(result.log_excerpt)


def test_nonzero_task_exit_is_not_hidden_by_success_logs():
    logs, ecs = clients(summary_messages(), stopped_task={
        "taskArn": "arn:task/test-task", "lastStatus": "STOPPED",
        "createdAt": NOW.replace(hour=5),
        "containers": [{
            "name": "bernoulli-backup-container", "exitCode": 137,
        }],
        "stoppedReason": "OutOfMemoryError",
    })

    result = assess(logs, ecs)

    assert result.severity == "error"
    assert any("OutOfMemoryError" in detail for detail in result.details)
    assert result.log_excerpt


def test_failed_start_reports_error_even_when_no_log_stream_exists():
    logs, ecs = clients([], stopped_task={
        "taskArn": "arn:task/test-task", "lastStatus": "STOPPED",
        "createdAt": NOW.replace(hour=5),
        "stopCode": "TaskFailedToStart",
        "stoppedReason": "CannotPullContainerError", "containers": [],
    })

    result = assess(logs, ecs)

    assert result.severity == "error"
    assert any(
        "CannotPullContainerError" in detail for detail in result.details
    )


def test_previous_days_completion_does_not_satisfy_todays_backup():
    yesterday = int(
        NOW.replace(day=28, hour=23).timestamp() * 1000
    )
    logs, ecs = clients(summary_messages(), created=yesterday)

    result = assess(logs, ecs)

    assert result.severity == "warning"
    assert result.runs_checked == 0


def test_empty_paginated_log_page_does_not_hide_the_final_summary():
    logs, ecs = clients(summary_messages(), empty_first_page=True)

    assert assess(logs, ecs).severity == "ok"


@pytest.mark.parametrize("missing_field", ["Failed:", "Data transferred:"])
def test_incomplete_summary_warns(missing_field):
    messages = [
        message for message in summary_messages()
        if missing_field not in message
    ]
    logs, ecs = clients(messages)

    assert assess(logs, ecs).severity == "warning"


@pytest.mark.parametrize("message, secret", [
    ('client_secret="private value"', "private value"),
    ('"access_token": "private"', "private"),
    ('SecretAccessKey="private"', "private"),
    ("Authorization: Bearer private", "private"),
    ("Authorization: private", "private"),
    ("https://example.test/download?sig=private", "sig=private"),
    ("AKIAABCDEFGHIJKLMNOP", "AKIAABCDEFGHIJKLMNOP"),
    ("eyJprivate.eyJprivate.private", "eyJprivate.eyJprivate.private"),
    (
        "-----BEGIN PRIVATE KEY-----\nprivate\n-----END PRIVATE KEY-----",
        "private",
    ),
])
def test_email_log_excerpts_redact_credentials_and_signed_urls(
    message, secret,
):
    assert secret not in monitor.redact_log("ERROR: " + message)


@pytest.fixture
def handler_session(monkeypatch):
    for key, value in {
        "AWS_REGION": "us-east-1", "MONITOR_TIMEZONE": "Asia/Jerusalem",
        "ECS_CLUSTER": "cluster", "TASK_FAMILY": "task",
        "BACKUP_LOG_GROUP": "logs", "BACKUP_CONTAINER": "container",
        "ALERT_TOPIC_ARN": "arn:topic",
    }.items():
        monkeypatch.setenv(key, value)
    session = Mock()
    monkeypatch.setattr(monitor.boto3, "Session", Mock(return_value=session))
    clock = Mock(wraps=datetime)
    clock.now.return_value = NOW
    monkeypatch.setattr(monitor, "datetime", clock)
    return session


def test_handler_is_silent_on_success_but_supports_a_labelled_test_email(
    monkeypatch, handler_session,
):
    monkeypatch.setattr(
        monitor, "assess_backup",
        Mock(return_value=monitor.CheckResult(files_uploaded=23)),
    )

    success = monitor.lambda_handler({}, None)

    assert not success["notification_sent"]
    handler_session.client.return_value.publish.assert_not_called()
    monitor.datetime.now.return_value = NOW.replace(month=12, day=1)
    test = monitor.lambda_handler({"test_email": True}, None)
    assert test["notification_sent"]
    publish = handler_session.client.return_value.publish.call_args.kwargs
    assert publish["Subject"].startswith("[TEST]")
    assert "monthly status" not in publish["Subject"]
    assert "TEST EMAIL" in publish["Message"]


@pytest.mark.parametrize("severity, check_time", [
    ("error", NOW),
    ("ok", NOW.replace(month=12, day=1)),
])
def test_dry_run_never_sends_alerts_or_monthly_status(
    monkeypatch, handler_session, severity, check_time,
):
    monitor.datetime.now.return_value = check_time
    monkeypatch.setattr(
        monitor, "assess_backup",
        Mock(return_value=monitor.CheckResult(severity=severity)),
    )

    result = monitor.lambda_handler({"dry_run": True}, None)

    assert result["severity"] == severity
    assert not result["notification_sent"]
    handler_session.client.return_value.publish.assert_not_called()


@pytest.mark.parametrize("check_time, monthly_status", [
    (datetime(2026, 12, 1, 6, tzinfo=timezone.utc), True),
    (datetime(2026, 12, 2, 6, tzinfo=timezone.utc), False),
    (datetime(2026, 11, 30, 22, 30, tzinfo=timezone.utc), True),
    (datetime(2026, 12, 1, 22, 30, tzinfo=timezone.utc), False),
    (datetime(2026, 6, 30, 21, 30, tzinfo=timezone.utc), True),
    (datetime(2026, 7, 1, 21, 30, tzinfo=timezone.utc), False),
])
def test_monthly_success_email_uses_the_local_first_day(
    monkeypatch, handler_session, check_time, monthly_status,
):
    monitor.datetime.now.return_value = check_time
    monkeypatch.setattr(
        monitor, "assess_backup",
        Mock(return_value=monitor.CheckResult(
            runs_checked=1,
            details=["2/2 jobs successful, 0 failed, 0 files uploaded."],
        )),
    )

    result = monitor.lambda_handler({}, None)

    assert result["severity"] == "ok"
    assert result["monthly_status"] == monthly_status
    assert result["notification_sent"] == monthly_status
    publish = handler_session.client.return_value.publish
    if monthly_status:
        publish.assert_called_once()
        email = publish.call_args.kwargs
        assert email["Subject"].startswith(
            "[OK] OneDrive backup monthly status"
        )
        assert "0 files uploaded" in email["Message"]
        assert "today's backup" in email["Message"]
        assert "previous month" in email["Message"]
        local_date = check_time.astimezone(
            ZoneInfo("Asia/Jerusalem")
        ).date().isoformat()
        assert local_date in email["Subject"]
    else:
        publish.assert_not_called()


@pytest.mark.parametrize("severity", ["warning", "error"])
def test_monthly_status_preserves_failures_and_sends_only_one_email(
    monkeypatch, handler_session, severity,
):
    monitor.datetime.now.return_value = NOW.replace(month=12, day=1)
    monkeypatch.setattr(
        monitor, "assess_backup",
        Mock(return_value=monitor.CheckResult(severity=severity)),
    )

    result = monitor.lambda_handler({}, None)

    assert result["severity"] == severity
    assert result["notification_sent"]
    publish = handler_session.client.return_value.publish
    publish.assert_called_once()
    assert publish.call_args.kwargs["Subject"].startswith(
        f"[{severity.upper()}] OneDrive backup monthly status"
    )


@pytest.mark.parametrize("severity", ["warning", "error"])
def test_handler_sends_one_classified_alert_with_safe_log_excerpts(
    handler_session, severity,
):
    messages = ["Starting OneDrive/SharePoint Backup"]
    if severity == "error":
        messages.extend([
            "2026-11-29 03:00:00 - onedrive_backup - ERROR - "
            "Upload blocked: client_secret=private",
            *summary_messages(failed=1),
        ])
    logs, ecs = clients(messages)
    sns = Mock()

    def make_client(service, **kwargs):
        return {"logs": logs, "ecs": ecs, "sns": sns}[service]

    handler_session.client.side_effect = make_client

    result = monitor.lambda_handler({}, None)

    assert result["severity"] == severity
    assert result["notification_sent"]
    sns.publish.assert_called_once()
    publish = sns.publish.call_args.kwargs
    assert publish["Subject"].startswith(f"[{severity.upper()}]")
    assert "private" not in publish["Message"]
    assert "CloudWatch logs:" in publish["Message"]
    if severity == "error":
        assert "Upload blocked" in publish["Message"]


def test_api_failure_sends_monitor_error_and_remains_a_failed_invocation(
    monkeypatch, handler_session,
):
    failure = ClientError(
        {"Error": {"Code": "AccessDenied", "Message": "Denied"}},
        "FilterLogEvents",
    )
    monkeypatch.setattr(
        monitor, "assess_backup", Mock(side_effect=failure),
    )

    with pytest.raises(ClientError):
        monitor.lambda_handler({}, None)

    publish = handler_session.client.return_value.publish.call_args.kwargs
    assert publish["Subject"].startswith("[ERROR]")
    assert "could not verify" in publish["Message"]
