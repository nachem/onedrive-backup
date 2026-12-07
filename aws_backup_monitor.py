"""Daily, read-only AWS backup verification and SNS email alerts."""

import json
import logging
import os
import re
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from typing import List, Mapping, Optional
from urllib.parse import quote
from zoneinfo import ZoneInfo

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError


LOGGER = logging.getLogger(__name__)
LOGGER.setLevel(logging.INFO)
IMPORTANT_EVENTS = (
    '?"Starting OneDrive/SharePoint Backup" ?"Summary:" ?"Total jobs:" '
    '?"Successful:" ?"Failed:" ?"Files uploaded:" ?"Data transferred:" '
    '?"Starting backup job:" ?"Backup job" ?"Uploaded:" ?"errors occurred:" '
    '?ERROR ?CRITICAL ?Traceback ?"Error:"'
)
ANSI_ESCAPE = re.compile(r"\x1b\[[0-?]*[ -/]*[@-~]")
ERROR_MESSAGE = re.compile(
    r" - (?:ERROR|CRITICAL) - |Traceback \(most recent call last\)"
    r"|^\W*Error:|\b\d+ errors occurred:"
)
SECRET_VALUE = re.compile(
    r"""(?ix)
    (["']?\b(?:client[_-]?secret|password|
    (?:aws[_-]?)?secret[_-]?access[_-]?key|access[_-]?token|
    refresh[_-]?token|(?:aws[_-]?)?session[_-]?token|api[_-]?key|
    authorization|token)\b["']?\s*[:=]\s*)
    (?:"[^"\n]*"|'[^'\n]*'|[^\s,;}\]]+)
    """
)


@dataclass
class BackupSummary:
    total: int
    successful: int
    failed: int
    uploaded: int


@dataclass
class CheckResult:
    severity: str = "ok"
    details: List[str] = field(default_factory=list)
    log_excerpt: List[str] = field(default_factory=list)
    log_links: List[str] = field(default_factory=list)
    runs_checked: int = 0
    files_uploaded: int = 0

    def issue(self, severity: str, detail: str) -> None:
        if severity == "error" or self.severity == "ok":
            self.severity = severity
        self.details.append(redact_log(detail))


def redact_log(message: str) -> str:
    message = ANSI_ESCAPE.sub("", message)
    message = re.sub(
        r"-----BEGIN [^\n]*PRIVATE KEY-----.*?"
        r"-----END [^\n]*PRIVATE KEY-----",
        "[PRIVATE KEY REDACTED]", message, flags=re.DOTALL,
    )
    message = re.sub(
        r"https?://[^\s<>\"']+", "[URL REDACTED]", message,
        flags=re.IGNORECASE,
    )
    message = re.sub(
        r"\b(?:Bearer|Basic)\s+[A-Za-z0-9._~+/\-=]+",
        "[AUTHORIZATION REDACTED]", message, flags=re.IGNORECASE,
    )
    message = SECRET_VALUE.sub(r"\1[REDACTED]", message)
    message = re.sub(
        r"\b(?:AKIA|ASIA)[A-Z0-9]{16}\b", "[AWS KEY REDACTED]", message,
    )
    message = re.sub(
        r"\beyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\b",
        "[TOKEN REDACTED]", message,
    )
    return message[:600]


def parse_summary(messages: List[str]) -> Optional[BackupSummary]:
    messages = [ANSI_ESCAPE.sub("", message) for message in messages]
    starts = [
        index for index, message in enumerate(messages)
        if re.search(r"\bSummary:\s*$", message)
    ]
    if not starts:
        return None
    values = {}
    complete = False
    for message in messages[starts[-1] + 1:]:
        match = re.search(
            r"\b(Total jobs|Successful|Failed|Files uploaded):\s*(\d+)\s*$",
            message,
        )
        if match:
            values[match.group(1)] = int(match.group(2))
        if re.search(r"\bData transferred:\s*\S", message):
            complete = True
    required = {"Total jobs", "Successful", "Failed", "Files uploaded"}
    if not complete or not required.issubset(values):
        return None
    if values["Successful"] + values["Failed"] != values["Total jobs"]:
        return None
    return BackupSummary(
        values["Total jobs"], values["Successful"],
        values["Failed"], values["Files uploaded"],
    )


def recovered_file_errors(messages: List[str], summary: BackupSummary) -> int:
    """Reconcile file errors across the deployed same-destination jobs."""
    started = set()
    completed = set()
    failed_jobs = set()
    failed_files = set()
    pending = set()
    current_job = None
    failure_count = 0
    reported_count = None
    for message in messages:
        message = ANSI_ESCAPE.sub("", message)
        start = re.search(r" - INFO - Starting backup job: (.+)$", message)
        end = re.search(
            r" - INFO - Backup job (.+) completed in [\d.]+ seconds$", message,
        )
        upload = re.search(
            r" - INFO - .*?\[Worker \d+\] Uploaded: (.+)$", message,
        )
        count = re.search(r"\b(\d+) errors occurred:\s*$", message)
        if start:
            if current_job is not None or start[1] in started:
                return 0
            current_job = start[1]
            started.add(current_job)
        elif end:
            if end[1] != current_job:
                return 0
            completed.add(current_job)
            current_job = None
        elif upload:
            if current_job is None:
                return 0
            pending.discard(upload[1])
        elif count:
            reported_count = int(count[1])
        elif ERROR_MESSAGE.search(message):
            if re.search(
                r"^\W*Error: Backup completed with errors; "
                r"see the results above\.\s*$", message,
            ):
                continue
            failure = re.search(
                r" - ERROR - (?:\[Worker \d+\] Upload failed for (.+?): "
                r"|\[Worker \d+\] No download URL for (.+)$"
                r"|Failed to refresh pending file (.+?): )", message,
            )
            rate_limit = re.search(
                r" - ERROR - .*?Rate limit exceeded after \d+ retries for (.+)$",
                message,
            )
            if current_job is None:
                return 0
            if failure:
                path = next(value for value in failure.groups() if value is not None)
                failure_count += 1
            elif rate_limit:
                path = rate_limit[1]
            else:
                return 0
            pending.add(path)
            failed_files.add(path)
            failed_jobs.add(current_job)
    if (
        not failure_count or pending or current_job is not None
        or started != completed or len(started) != summary.total
        or summary.failed > len(failed_jobs)
        or (
            reported_count != failure_count
            and not (reported_count is None and summary.failed == 0)
        )
    ):
        return 0
    return len(failed_files)


def log_link(region: str, log_group: str, stream: str = "") -> str:
    def encode(value: str) -> str:
        return quote(quote(value, safe=""), safe="").replace("%", "$")

    fragment = "#logsV2:log-groups/log-group/" + encode(log_group)
    if stream:
        fragment += "/log-events/" + encode(stream)
    return (
        f"https://{region}.console.aws.amazon.com/cloudwatch/home"
        f"?region={region}{fragment}"
    )


def collect_tasks(ecs, cluster: str, family: str) -> List[dict]:
    tasks: dict[str, dict] = {}
    paginator = ecs.get_paginator("list_tasks")
    for desired_status in ("RUNNING", "STOPPED"):
        for page in paginator.paginate(
            cluster=cluster, family=family, desiredStatus=desired_status,
        ):
            arns = page["taskArns"]
            for offset in range(0, len(arns), 100):
                response = ecs.describe_tasks(
                    cluster=cluster, tasks=arns[offset:offset + 100],
                )
                for failure in response.get("failures", []):
                    if failure.get("reason") != "MISSING":
                        raise RuntimeError(
                            "ECS task inspection failed: " + str(failure)
                        )
                    LOGGER.info(
                        "ECS no longer retains a task; verify its logs."
                    )
                tasks.update(
                    (task["taskArn"], task) for task in response["tasks"]
                )
    return list(tasks.values())


def assess_backup(
    logs, ecs, now: datetime, *, cluster: str, family: str,
    log_group: str, container: str, region: str,
    timezone_name: str = "Asia/Jerusalem",
) -> CheckResult:
    if now.tzinfo is None:
        raise ValueError("The check time must include a timezone.")
    local_now = now.astimezone(ZoneInfo(timezone_name))
    day_start = local_now.replace(hour=0, minute=0, second=0, microsecond=0)
    start_ms = int(day_start.timestamp() * 1000)
    end_ms = int(now.timestamp() * 1000)
    result = CheckResult()
    tasks = collect_tasks(ecs, cluster, family)
    active_ids = set()
    failed_tasks = {}
    for task in tasks:
        task_id = task["taskArn"].rsplit("/", 1)[-1]
        if task["lastStatus"] != "STOPPED":
            active_ids.add(task_id)
            result.issue(
                "warning",
                f"Task {task_id} has not finished: {task['lastStatus']}.",
            )
        else:
            started = task.get("startedAt") or task["createdAt"]
            if started < day_start:
                continue
            exits = [
                item["exitCode"] for item in task.get("containers", [])
                if item["name"] == container and "exitCode" in item
            ]
            if any(code != 0 for code in exits) or task.get("stopCode") in (
                "TaskFailedToStart", "SpotInterruption", "TerminationNotice",
            ):
                failed_tasks[task_id] = (task, exits)

    runs: dict[str, List[str]] = {}
    paginator = logs.get_paginator("filter_log_events")
    for page_number, page in enumerate(paginator.paginate(
        logGroupName=log_group,
        logStreamNamePrefix=f"ecs/{container}/",
        startTime=start_ms,
        endTime=end_ms,
        filterPattern=IMPORTANT_EVENTS,
        PaginationConfig={"PageSize": 1000},
    )):
        if page_number >= 50:
            raise RuntimeError(
                "Too many log pages to verify the backup completely."
            )
        for event in page["events"]:
            runs.setdefault(event["logStreamName"], []).append(
                event["message"]
            )

    for stream, messages in runs.items():
        metadata = logs.describe_log_streams(
            logGroupName=log_group, logStreamNamePrefix=stream, limit=1,
        )["logStreams"]
        matching = [
            item for item in metadata if item["logStreamName"] == stream
        ]
        if not matching:
            raise RuntimeError(f"Cannot verify log stream age: {stream}")
        created_today = start_ms <= matching[0]["creationTime"] <= end_ms
        task_id = stream.rsplit("/", 1)[-1]
        errors = [
            message for message in messages
            if ERROR_MESSAGE.search(ANSI_ESCAPE.sub("", message))
        ]
        summary = parse_summary(messages) if created_today else None
        recovered = (
            recovered_file_errors(messages, summary)
            if summary and task_id not in active_ids else 0
        )
        if recovered:
            errors = []
            result.details.append(
                f"Task {task_id}: all {recovered} file failures recovered "
                "by successful uploads later in the same run."
            )
            if task_id in failed_tasks:
                task, exits = failed_tasks[task_id]
                # Only the CLI's stale file-error exit is explained by recovery.
                if (
                    exits == [1]
                    and task.get("stopCode") in (None, "EssentialContainerExited")
                    and task.get("stoppedReason") == "Essential container in task exited"
                ):
                    del failed_tasks[task_id]
        failed_summary = bool(summary and summary.failed and not recovered)
        run_error = (
            bool(errors) or failed_summary or task_id in failed_tasks
        )
        if errors:
            result.issue("error", f"Task {task_id} logged backup errors.")
        if created_today:
            result.runs_checked += 1
            if summary is None:
                result.issue(
                    "warning",
                    f"Task {task_id} has no complete final backup summary.",
                )
            else:
                result.files_uploaded += summary.uploaded
                result.details.append(
                    f"Task {task_id}: {summary.successful}/{summary.total} "
                    f"jobs successful, {summary.failed} failed, "
                    f"{summary.uploaded} files uploaded."
                )
                if failed_summary or summary.total == 0:
                    result.issue(
                        "error",
                        f"Task {task_id} did not complete all backup jobs.",
                    )
                    run_error = True
                elif task_id in active_ids:
                    result.issue(
                        "warning",
                        f"Task {task_id} printed results but is still active.",
                    )
        if run_error:
            tail = logs.get_log_events(
                logGroupName=log_group, logStreamName=stream,
                limit=15, startFromHead=False,
            )["events"]
            for message in errors + [event["message"] for event in tail]:
                entry = f"{task_id}: {redact_log(message)}"
                if entry not in result.log_excerpt:
                    result.log_excerpt.append(entry)
        result.log_links.append(log_link(region, log_group, stream))

    for task_id, (task, exits) in failed_tasks.items():
        result.issue(
            "error",
            f"Task {task_id} failed: "
            f"{task.get('stoppedReason', 'nonzero container exit')} "
            f"(exit codes: {exits}).",
        )

    if result.runs_checked == 0:
        result.issue(
            "warning",
            "No backup run with logs started today. The daily backup "
            "may not have started, or its logs are missing.",
        )
    if not result.log_links:
        result.log_links.append(log_link(region, log_group))
    result.log_excerpt = result.log_excerpt[:20]
    return result


def publish_result(
    sns, topic_arn: str, result: CheckResult, checked_at: datetime,
    test_email: bool = False,
) -> None:
    label = "TEST" if test_email else result.severity.upper()
    monthly_status = checked_at.day == 1 and not test_email
    title = (
        "OneDrive backup monthly status" if monthly_status
        else "OneDrive backup"
    )
    subject = f"[{label}] {title} - {checked_at.date().isoformat()}"
    sections = [
        f"Backup check: {checked_at.isoformat()}",
        f"Status: {result.severity.upper()}",
        "",
        *result.details,
    ]
    if test_email:
        sections.insert(
            0, "TEST EMAIL: daily backup monitoring is configured.",
        )
    elif monthly_status:
        sections = [
            "Monthly health check: today's backup status.",
            "This is not a report of all backups in the previous month.",
            "",
            *sections,
        ]
    if result.log_excerpt:
        sections.extend(["", "Relevant logs (sensitive values redacted):"])
        sections.extend(result.log_excerpt)
    sections.extend(["", "CloudWatch logs:", *result.log_links])
    sns.publish(
        TopicArn=topic_arn, Subject=subject,
        Message="\n".join(sections)[:20000],
    )


def lambda_handler(event: Mapping[str, object], context: object) -> dict:
    dry_run = event.get("dry_run", False)
    test_email = event.get("test_email", False)
    if not isinstance(dry_run, bool) or not isinstance(test_email, bool):
        raise ValueError("dry_run and test_email must be booleans.")
    if dry_run and test_email:
        raise ValueError("A dry run cannot send a test email.")
    region = os.environ["AWS_REGION"]
    timezone_name = os.environ["MONITOR_TIMEZONE"]
    now = datetime.now(timezone.utc)
    checked_at = now.astimezone(ZoneInfo(timezone_name))
    monthly_status = checked_at.day == 1 and not test_email
    config = Config(
        connect_timeout=5, read_timeout=10,
        retries={"mode": "standard", "total_max_attempts": 3},
    )
    session = boto3.Session(region_name=region)
    sns = session.client("sns", config=config)
    try:
        result = assess_backup(
            session.client("logs", config=config),
            session.client("ecs", config=config),
            now,
            cluster=os.environ["ECS_CLUSTER"],
            family=os.environ["TASK_FAMILY"],
            log_group=os.environ["BACKUP_LOG_GROUP"],
            container=os.environ["BACKUP_CONTAINER"],
            region=region, timezone_name=timezone_name,
        )
    except (BotoCoreError, ClientError, RuntimeError) as error:
        LOGGER.exception("Daily backup verification could not complete.")
        if not dry_run:
            failure = CheckResult()
            failure.issue(
                "error",
                f"The monitor could not verify the backup: {error}",
            )
            publish_result(
                sns, os.environ["ALERT_TOPIC_ARN"], failure,
                checked_at,
            )
        raise
    notification_sent = not dry_run and (
        result.severity != "ok" or test_email or monthly_status
    )
    if notification_sent:
        publish_result(
            sns, os.environ["ALERT_TOPIC_ARN"], result,
            checked_at, test_email,
        )
    LOGGER.info(
        "Backup check result: %s",
        json.dumps({
            "severity": result.severity,
            "runs_checked": result.runs_checked,
            "files_uploaded": result.files_uploaded,
            "notification_sent": notification_sent,
            "dry_run": dry_run,
            "monthly_status": monthly_status,
        }),
    )
    return {
        **asdict(result), "notification_sent": notification_sent,
        "dry_run": dry_run, "monthly_status": monthly_status,
    }
