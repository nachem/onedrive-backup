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


def recovered_messages():
    return [
        "Starting OneDrive/SharePoint Backup",
        "2026-11-29 03:00:00 - onedrive_backup - INFO - Starting backup job: all",
        "2026-11-29 03:01:00 - onedrive_backup - ERROR - "
        "[Worker 13] Upload failed for photos/image.jpg: Failed to download: HTTP 503",
        "2026-11-29 03:02:00 - onedrive_backup - INFO - "
        "Backup job all completed in 120.00 seconds",
        "2026-11-29 03:02:00 - onedrive_backup - INFO - "
        "Starting backup job: onedrive_backup",
        "2026-11-29 03:03:00 - onedrive_backup - INFO - "
        "[Worker 5] Uploaded: photos/image.jpg",
        "2026-11-29 03:04:00 - onedrive_backup - INFO - "
        "Backup job onedrive_backup completed in 120.00 seconds",
        *summary_messages(uploaded=1, failed=1)[1:],
        "1 errors occurred:",
        "Error: Backup completed with errors; see the results above.",
    ]


@pytest.mark.parametrize("monthly_status", [False, True])
def test_recovered_file_failure_sends_only_the_monthly_health_email(
    handler_session, monthly_status,
):
    check_time = NOW.replace(month=12, day=1) if monthly_status else NOW
    monitor.datetime.now.return_value = check_time
    logs, ecs = clients(
        recovered_messages(),
        created=int(check_time.replace(hour=5).timestamp() * 1000),
    )
    sns = Mock()
    handler_session.client.side_effect = lambda service, **kwargs: {
        "logs": logs, "ecs": ecs, "sns": sns,
    }[service]

    result = monitor.lambda_handler({}, None)

    assert result["severity"] == "ok"
    assert result["notification_sent"] == monthly_status
    assert any("recovered" in detail for detail in result["details"])
    if monthly_status:
        sns.publish.assert_called_once()
        assert sns.publish.call_args.kwargs["Subject"].startswith(
            "[OK] OneDrive backup monthly status"
        )
    else:
        sns.publish.assert_not_called()


@pytest.mark.parametrize("case", [
    "no_upload", "different_path", "later_failure", "unknown_error",
    "incomplete_summary", "unexplained_job_failure", "unexplained_file_error",
])
def test_recovery_requires_complete_evidence_for_every_failure(case):
    messages = recovered_messages()
    if case == "no_upload":
        messages = [message for message in messages if "Uploaded:" not in message]
    elif case == "different_path":
        messages = [
            message.replace("Uploaded: photos/image.jpg", "Uploaded: other/image.jpg")
            for message in messages
        ]
    elif case == "later_failure":
        messages.insert(6, messages[2])
        messages[-2] = "2 errors occurred:"
    elif case == "unknown_error":
        messages.insert(
            6, "2026-11-29 03:03:00 - onedrive_backup - ERROR - "
            "Failed to save delta checkpoint",
        )
    elif case == "incomplete_summary":
        messages = [
            message for message in messages if "Data transferred:" not in message
        ]
    elif case == "unexplained_job_failure":
        messages = [
            message.replace("Successful: 1", "Successful: 0")
            .replace("Failed: 1", "Failed: 2")
            for message in messages
        ]
    elif case == "unexplained_file_error":
        messages[-2] = "2 errors occurred:"
    logs, ecs = clients(messages)

    assert assess(logs, ecs).severity == "error"


def test_recovered_file_does_not_hide_a_still_active_task():
    logs, ecs = clients(recovered_messages(), active=True)

    assert assess(logs, ecs).severity != "ok"


def test_another_tasks_upload_cannot_clear_a_file_failure():
    messages = recovered_messages()
    upload = next(message for message in messages if "Uploaded:" in message)
    logs, ecs = clients([
        message for message in messages if message != upload
    ])
    other_stream = STREAM.replace("test-task", "other-task")
    pages = logs.get_paginator.return_value.paginate.return_value
    pages[0]["events"].extend(
        {"logStreamName": other_stream, "message": message}
        for message in [upload, *summary_messages(uploaded=1)]
    )
    logs.describe_log_streams.side_effect = lambda **kwargs: {
        "logStreams": [{
            "logStreamName": kwargs["logStreamNamePrefix"],
            "creationTime": CREATED,
        }],
    }

    assert assess(logs, ecs).severity == "error"


@pytest.mark.parametrize("exit_code, reason, severity", [
    (1, "Essential container in task exited", "ok"),
    (137, "OutOfMemoryError", "error"),
])
def test_only_the_recovered_file_reporting_exit_is_suppressed(
    exit_code, reason, severity,
):
    logs, ecs = clients(recovered_messages(), stopped_task={
        "taskArn": "arn:task/test-task", "lastStatus": "STOPPED",
        "createdAt": NOW.replace(hour=5),
        "stopCode": "EssentialContainerExited",
        "containers": [{
            "name": "bernoulli-backup-container", "exitCode": exit_code,
        }],
        "stoppedReason": reason,
    })

    assert assess(logs, ecs).severity == severity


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
