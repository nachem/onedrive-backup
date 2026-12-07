# OneDrive Backup: AWS ECS Fargate Spot Deployment Guide

This guide provides complete, step-by-step infrastructure-as-code instructions to deploy a cost-optimized, containerized backup system on AWS using the CLI. The setup is designed for large-scale data (2TB+) with high efficiency and minimal overhead.

---

## System Architecture

- **Compute:** AWS ECS Fargate Spot (70–90% discount compared to On-Demand)
- **Scheduling:** EventBridge Scheduler with a 4-hour flexible window to maximize Spot availability
- **Storage:** Amazon S3 Glacier Instant Retrieval (`GLACIER_IR`) for backup
  payloads; request and data retrieval charges apply
- **Networking:** AWS VPC (Public Subnets) with same-region data transfer optimization

---

## Operating the Existing AWS Backup

Start investigations with the deployed ECS task and CloudWatch logs, not
`run_local.py` or local log files. The setup commands below use generic
`onedrive-*` names; the existing deployment uses different names.

### Resource discovery and current deployment

Verified on 2026-11-17 (recheck AWS before making operational changes):

| Resource | Deployed value |
| --- | --- |
| Region | `us-east-1` |
| ECS cluster | `bernoulli-cluster` |
| Task definition | `bernoulli-backup-task:10` |
| Container | `bernoulli-backup-container` |
| ECR repository and image tag | `bernoulli/onedrive-backup:incremental-retry-fix-20261117-deff15ad` |
| CloudWatch log group | `/ecs/bernoulli-backup` |
| EventBridge schedule | `BernoulliDailyBackup` |
| Schedule | `cron(0 2 * * ? *)`, `Asia/Jerusalem` |
| Capacity provider | `FARGATE_SPOT` |

Discover resources rather than assuming these values are permanent:

```powershell
aws ecs list-clusters --region us-east-1 --no-cli-pager
aws scheduler list-schedules --region us-east-1 --no-cli-pager
aws scheduler get-schedule --name BernoulliDailyBackup --region us-east-1 --no-cli-pager
```

The schedule allows a 240-minute flexible **start** window, so a 02:00 schedule
can start later. This is not a task execution timeout or an overlap lock:
another day's task can start while an earlier task is still running.
Scheduler retries are disabled; the target has an SQS dead-letter queue.

### Glacier storage and access-cost safety

Verified on 2026-12-04: backup uploads explicitly select **S3 Glacier Instant
Retrieval (`GLACIER_IR`)**, not S3 Intelligent-Tiering. The existing
`bernoulli-backup` bucket also has an enabled `MoveToGlacierIR` lifecycle rule
with a zero-day transition and no prefix filter. Do not assume that every
object has the same storage class; small control/checkpoint objects can
remain in Standard.

Glacier Instant Retrieval permits immediate reads without a restore request.
That does **not** make reads free. AWS bills request counts separately from
retrieved bytes. A `HeadObject` call reads metadata without downloading the
object body, but still incurs a request charge at the object's storage-class
rate. A full metadata scan can therefore cost money even with zero uploads
and no backup-content downloads.

- Use CloudWatch summaries, saved incremental checkpoints, and source delta
  queries for routine checks. Limit S3 metadata requests to the objects needed
  for the investigation; do not scan every backup object by default.
- Obtain approval and estimate request/retrieval costs before full
  verification scans, bulk `HeadObject` operations, backup-content downloads,
  recursive `aws s3 sync` or `cp`, checksum verification that reads content,
  server-side copies, or restores. Read-only operations are not necessarily
  free.
- A backup dry run can still issue one `HeadObject` per queued file: the
  duplicate check occurs before the worker's dry-run branch. Do not use a
  full dry run as a cost-free diagnostic.
- Preserve delta checkpoints and durable failed-file retries. An expired
  checkpoint can require a recovery scan, but overlapping jobs and repeated
  scans after a single failed file are avoidable. Do not delete checkpoints
  or skip to an arbitrary current token to avoid request costs.
- Keep operational metadata readily accessible. Review the broad lifecycle
  rule before changing it; do not bulk-copy existing objects or change their
  storage class as a troubleshooting shortcut.

In Cost Explorer, distinguish `Requests-GIR-Tier2` / `HeadObject` request fees
from `Retrieval-GIR` byte-retrieval fees. Same-region networking does not waive
either charge. See [S3 pricing](https://aws.amazon.com/s3/pricing/) and
[HeadObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_HeadObject.html).

### Inspect running tasks and their logs

These commands are read-only. Substitute the task ARN and log stream discovered
in the preceding commands.

```powershell
aws ecs list-tasks --cluster bernoulli-cluster --region us-east-1 --no-cli-pager
aws ecs describe-tasks --cluster bernoulli-cluster --tasks <task-arn> --region us-east-1 --no-cli-pager
aws ecs describe-task-definition --task-definition bernoulli-backup-task:10 --region us-east-1 --query 'taskDefinition.containerDefinitions[].{name:name,image:image,logs:logConfiguration}' --no-cli-pager
aws logs describe-log-streams --log-group-name /ecs/bernoulli-backup --order-by LastEventTime --descending --limit 5 --region us-east-1 --no-cli-pager
aws logs get-log-events --log-group-name /ecs/bernoulli-backup --log-stream-name <log-stream-name> --limit 50 --no-start-from-head --region us-east-1 --no-cli-pager
```

The stream format is `ecs/<container-name>/<task-id>`. Match the task ID:
the newest log stream may belong to another scheduled run. Application log
timestamps in the observed deployment are UTC; ECS CLI timestamps may display
the local timezone.

`RUNNING` only means the container process has not exited, not that backup work
is progressing. Compare `startedAt`, the last log timestamp, worker messages,
and completion/error summaries. At the verification date, ECS Exec and
Container Insights were disabled and the container had no health check.
Stopped tasks are retained by ECS only temporarily; use CloudWatch logs when
`describe-tasks` reports `MISSING`.

On Windows, if AWS CLI reports a `charmap` encoding error on emoji in logs,
enable UTF-8 output in the terminal or use `--query` to select ASCII-only
messages, such as `events[?contains(message, 'timed out')].message`.
An encoding error is not evidence that the log stream is empty.

### Known stuck-job failure and recovery

The 2026-11-16 run exposed a worker lifecycle bug:

1. All 20 upload workers exited after a 40-second empty-queue poll while the
   producer was still scanning.
2. The producer subsequently attempted 41 enqueues into a 40-slot queue.
3. With no consumers left, the 41st enqueue blocked indefinitely. Logs ended
   without a completion message, but ECS kept the process `RUNNING`.

An idle poll must continue waiting; only the end-of-input sentinel or an
explicit stop request should terminate a worker. The producer must send
sentinels even when scanning raises an exception. Offline regression coverage:

```powershell
$env:PYTHONPATH = Join-Path (Get-Location) 'src'
python -m pytest tests\test_worker_lifecycle.py tests\test_stream_upload_memory.py tests\test_delta_recovery.py tests\test_backup_cli.py -q
```

After confirming a task is stalled, obtain approval before stopping it:

```powershell
aws ecs stop-task --cluster bernoulli-cluster --task <task-arn> --reason "Confirmed backup worker queue deadlock" --region us-east-1 --no-cli-pager
```

Stopping a task does not fix its image. The [Dockerfile](Dockerfile) copies a
prebuilt Linux executable from `dist/onedrive-backup-portable-linux`; editing
Python source or rebuilding only the Docker layer does not update that binary.
Rebuild the Linux executable from the fixed source, build and push a new image
tag, register a new task-definition revision referencing it, and verify the
schedule targets the intended family/revision. The observed schedule references
the family without a revision. Verify the replacement task's image digest,
continued progress beyond the idle period, and successful backup completion.
Do not delete S3 backup metadata or start overlapping real backups as a
troubleshooting shortcut.

On 2026-11-17, the worker lifecycle fix was built and deployed as revision 7,
pinned to image digest
`sha256:85c7766b0f1016f2a35c910852f963986b7d152d39218a61c35f42bd6a9b71d6`.
The build ran the four offline regression tests and smoke-tested the executable
in the production runtime image. The previous image's configuration was
preserved and verified by matching SHA-256 hashes. The stalled revision 6 task
was stopped before launching the replacement, avoiding overlapping backups.
The existing schedule targets the task-definition family without a revision,
so subsequent scheduled runs resolve to the latest active revision.

The first replacement passed the old queue deadlock point but was killed for
exceeding its 512 MB memory limit while uploading a 290,489,648-byte file.
`response.content` followed by `BytesIO` buffered the full download in memory.
Downloads now use 1 MB chunks written to an automatically cleaned temporary
file. S3 multipart uploads use a single transfer thread per file worker, and
credential-refresh retries rewind that file instead of downloading it again.
Two additional regression cases exercise a 64 MB upload, require peak traced
Python memory below 8 MB, and verify complete replay on credential expiration.
Temporary files use task ephemeral storage; size that storage for the largest
concurrent downloads rather than increasing RAM to fit entire files.

Revision 8 includes both fixes, still at 256 CPU units and 512 MB RAM, and pins
image digest
`sha256:d9c4deb7fffb70bfebe13d4fd35468998e8053caa1ecded24a72fcf6afb40a57`.
The optimized Linux executable was built and smoke-tested in a temporary
Fargate build task after local Docker/WSL became unresponsive. All six
regression tests passed in that Linux environment. An executable-only image
layer preserved the original runtime, entrypoint, and configuration. Temporary
S3 build artifacts were deleted and build-only task definitions deregistered.

### Expired delta checkpoints and timestamp recovery

The old recovery path performed a recursive timestamp-filtered folder scan,
then enumerated delta again to obtain a new checkpoint. The `/children`
endpoint does not support `$filter`; attempting it for every folder caused
repeated HTTP 400 responses and unnecessary fallback requests.

Recovery now tries the saved delta link, then a URL-encoded timestamp as
`/drive/root/delta?token=<timestamp>`. Microsoft supports timestamp tokens for
OneDrive for Business and SharePoint, but not personal OneDrive. If timestamp
recovery returns HTTP 400 or 410, recovery performs one fresh, paged delta
enumeration instead of traversing `/children`. That enumeration checks existing
S3 objects and skips files already backed up. If fresh enumeration fails, the
error is reported rather than silently accepting an incomplete scan or looping.

During investigation, a stored checkpoint timestamp from 2026-08-25 also
returned HTTP 410 (`resyncRequired`). A timestamp cannot recover changes older
than Graph's retained history: that case requires a full delta resynchronization.
Choosing a newer time just to make the request succeed risks missing backups.
See Microsoft's [timestamp-based delta example](https://learn.microsoft.com/en-us/graph/api/driveitem-delta?view=graph-rest-1.0#example-4-retrieving-delta-results-using-a-timestamp).

Revision 9 saved per-item delta checkpoints only after workers finished without
errors. This prevented a failed file from being forgotten but also prevented
incremental progress for its entire drive. The retry-aware implementation below
replaces that restriction. The fallback timestamp remains the start of the item
scan, not its completion, so edits made during the scan remain eligible for
recovery. Dry runs never write checkpoints; source-level successful-backup
timestamps are not advanced when processing reports errors.

Revision 9 deploys this recovery and checkpoint logic together with the worker
and memory fixes, pinned to
`sha256:8e5d141ab0155d826ec839d5a6a65b88a974b725d170bf9cb3e4196531ff7644`.
All 17 focused tests passed locally and in the Linux build. The replacement
started at 09:04:29 Jerusalem time on 2026-11-17.

Fresh delta resynchronization enumerates all file metadata and may enqueue old
files for S3 verification; queuing is not the same as uploading. Workers compare
the source modification time against S3's `source-modified-time` metadata and
skip matching objects. A global date cutoff is deliberately not applied to
full resynchronization: old-dated files might be newly copied or missing from
the backup. This recovery can take hours for millions of files. Do not treat
one newly saved per-item checkpoint as completion of the entire backup.

Validation on 2026-11-17 counted **164,624 unique live source files** across four
accessible drives: 164,148 in OneDrive and 476 in SharePoint. This metadata-only
count took 563 seconds and did not download content or change checkpoints.
It is not the number of queue entries: overlapping jobs and repeated delta
entries can cause the same file to be checked more than once.

The deployed configuration enables two jobs targeting the same S3 destination.
The first covers all configured OneDrive users plus SharePoint; the second
repeats the all-user OneDrive source and adds an already-covered individual
user with the same folder filters. The current entrypoint does not select
`--job`, so both jobs execute. Confirm the intended job selection before
changing the deployment; selecting the covering job explicitly avoids these
redundant scans. Job selection has not been changed as part of this deployment.

The first job finished after **3,637.19 seconds** (60 minutes 37 seconds), but
one OneDrive download failed with HTTP 403. A fresh metadata request confirmed
that this item has a `malware` facet, and a fresh authenticated content request
was also blocked. Do not bypass this protection or manually advance the
affected checkpoint without preserving its retry. Resolve the file's security
status through the normal Microsoft 365 process. Under revision 9, the affected
drive had to recover again because its incomplete backup did not commit a new
delta checkpoint; revision 10 removes this repeated-drive-scan behavior.
Completion of the first job alone does not establish that the ECS task exited:
the overlapping second job follows it.

The full revision 9 task
`8737caee306942afb5bbb3f657cb6134` **exited naturally** at
**12:03:42 Jerusalem time on 2026-11-17**, after **10,752.166 seconds**
(2 hours 59 minutes 12 seconds). ECS reported `STOPPED`,
`Essential container in task exited`, and container exit code **1**. The worker
deadlock and upload OOM did not recur; this was not a clean-success run.

Final application output reported two completed jobs, 469,009 file-processing
operations (including repeated checks), and **647 successful uploads**.
All **three** error logs were HTTP 403 download failures for the **same**
malware-flagged file. Four checkpoint-save events were logged; the affected
drive's incomplete checkpoints were not advanced. There were no unsupported
filter warnings.

The CLI also hit an existing reporting bug while displaying file errors:
`rich.print(..., style="red")` rejects the `style` keyword. The final log
contained `unexpected keyword argument 'style'`, explaining the nonzero exit
after the results table. Its `Successful: 2` / `Failed: 0` job summary counts
completed job status, not absence of file errors, and must not be used alone
as a backup-health check. The reporting bug and overlapping job selection
were not changed in revision 9.

### Retry-aware incremental checkpoints

Revision 10 pins image digest
`sha256:93cbeed9792b7ceaa84694bc414220b51020da7daabd14ed3206cf8fa77ca7ad`.
All **31 focused regression tests** passed locally and in its Linux build.
The published image passed a production-runtime smoke test at 256 CPU units
and 512 MB; its configuration SHA-256 remained
`ccd1370e6dcdb3ab3a92134622c1f060b455d0d59cc5e17785d9764e9649ee30`.
The schedule still targets the task family and therefore selects this revision.

After complete delta enumeration and worker shutdown, the application writes
the new delta link and a `failed_files` list **together in the same S3 checkpoint
object**, even when individual files failed. Retry records contain only the
file ID, backup path, and path prefix, never an expiring download URL.
On the next run:

- Delta requests enumerate only changes since the saved link.
- Pending files not already returned by delta are looked up directly by ID,
  using fresh metadata and download URLs.
- A successful upload or matching S3 object clears the pending retry.
- A deleted file clears its retry after the source confirms it no longer exists.
- A failed upload or metadata lookup remains pending and is reported explicitly.

One failed file no longer forces the rest of its drive through S3 checks.
Incomplete enumeration, an untracked worker failure, checkpoint read corruption,
or checkpoint write failure must still be reported; they do not justify skipping
unknown work. Failed-file retries and their checkpoint are never persisted
separately, avoiding a token that advances while losing its failures.

Jobs with file errors are now reported as failed, and the CLI displays those
errors without the Rich formatting exception. Such a run exits promptly with
code **1**, not a misleading clean-success code. Malware protection is not
bypassed. Overlapping job selection remains unchanged, so the same pending
file can be retried in more than one job without rescanning its drive.

For the one-time upgrade, the earlier full run was verified to have finished
both jobs with no file errors other than the same blocked item. Its start time,
`2026-11-17T07:04:29.954000Z`, was used as a conservative recovery anchor.
Graph timestamp recovery completed in 26 pages with **zero active file
changes**. Two expired checkpoint objects were conditionally updated with
the real server-returned delta link and the blocked file preserved as pending
in each. This reused verified completed work, not an arbitrary "latest" token.
Do not manually skip to the present: any returned file changes must first be
backed up or durably preserved as pending work alongside the new checkpoint.

Two consecutive production revision 10 runs verified the behavior:

| Task ID | Jerusalem start / stop, 2026-11-17 | ECS runtime | Files uploaded |
| --- | --- | --- | --- |
| `7235a9cc74d64942b22859374907b47e` | 18:03:05 / 18:03:52 | 46.884 seconds | 0 |
| `a519982716764a9e9ad756bfe334756c` | 18:05:03 / 18:05:59 | 55.234 seconds | 0 |

Both tasks exited naturally, used the pinned revision 10 digest, and performed
**zero full resynchronizations**. Each run processed only **three retry
entries for the same blocked file** because the jobs overlap, rather than
checking the rest of the drive. All five stored checkpoints advanced (seven
checkpoint writes per run, including repeated sources). The file remained
durably pending in both affected source checkpoints. Temporary recovery
snapshots were removed after both runs were verified.

Both tasks returned exit code **1** solely for the known file's three HTTP 403
failures, with both jobs correctly reported as failed and no CLI formatting
exception. This verifies short incremental execution, **not** a malware-free,
complete backup. The blocked file still requires normal Microsoft 365 security
resolution.

### Daily alerts and monthly health email

The independent monitor checks the backup once daily at **12:00
Asia/Jerusalem**, after the backup's 02:00–06:00 flexible start window. It
does not stop tasks, launch backups, change checkpoints, or rebuild the image.

- No run logged today, an incomplete final summary, or a still-active task
  produces a **warning**.
- Unresolved failed jobs or file errors, failed starts, and unexplained
  nonzero task exits produce an **error**, with bounded, redacted log excerpts
  and CloudWatch links. A monitor API failure is also reported, then raised.
- A complete successful summary, or a complete run whose file errors all
  recovered through later successful uploads, is silent except on the
  **1st of each month**, including zero-upload runs.
  A previous day's completion or absence of running tasks is not proof
  that today's backup succeeded.

Recovery must be proven for every failed file by a later successful upload
of its exact path **in the same ECS task**. The deployed overlapping jobs
share the same S3 destination and prefix; this is required for cross-job
recovery matching. Recheck that invariant before changing their destinations.
The monitor also requires complete job boundaries, a final summary, and a
matching CLI file-error count. A success before a failure, a different path,
another task's upload, a still-active task, or an unrelated error cannot clear
the alert. The CLI's normal exit code 1 can be ignored only when those checks
prove that its stale file-error report is the sole remaining failure.
Missing logs and incomplete summaries never count as successful recovery.

The monitor does not add retries or change the backup schedule. File downloads
allow **5 total attempts** for HTTP 429 (four retries), respecting `Retry-After`
or exponential backoff. Delta enumeration allows five retries after its first
HTTP 429 response. HTTP 503 has no immediate download retry. Overlapping jobs
can retry the file later in the same task. Unresolved files remain in their
checkpoint for subsequent daily runs until they succeed or source deletion
is confirmed; there is no fixed daily-run retry limit. The YAML
`retry_attempts: 3` setting is not used by these download loops.

On the 1st, the same 12:00 Jerusalem check sends a **monthly status email**
even when the backup is healthy or its file failures all recovered. It includes
that day's results, upload count, recovery evidence, and log links. This confirms
the monitor is working; it does not certify every backup from the previous month.
Warnings and errors retain their severity and send one email, not a second
monthly message. No extra schedule or Lambda invocation is needed.

Deploy or update the CloudFormation stack from the repository root:

```powershell
$email = Read-Host 'Alert recipient email'
python deploy_aws_monitor.py --email $email --expected-account <account-id> --region us-east-1
```

The stack `bernoulli-backup-monitor` owns the SNS topic/subscription, a
128 MB on-demand Python Lambda, its seven-day log group, least-privilege IAM
roles, and `bernoulli-backup-monitor-daily`. The backup schedule is unchanged.
One standard CloudWatch alarm also emails if the monitor itself errors or
times out; it does not run another backup check. Its cost is subject to the
account's shared free alarm allowance.
The deployment embeds the standalone monitor source in CloudFormation;
no S3 deployment bucket, NAT gateway, or new dependency is required.
The recipient is a masked deployment parameter, never committed to source.
**Confirm the SNS subscription email before expecting any notifications.**

For read-only verification, invoke the function with `{"dry_run": true}`.
For an explicitly labelled delivery test, use `{"test_email": true}`.
Normal scheduled input is `{}`; successful backups send an email only on the
1st of the month, using the monitor's `Asia/Jerusalem` date. A delivery test
sends a labelled email only when explicitly requested.
SNS is at-least-once delivery, so duplicate delivery remains possible.

Deployment verification on 2026-11-29 confirmed the SNS subscription and
published a labelled test email. A real one-time Scheduler invocation
verified the Scheduler-to-Lambda permissions and was automatically deleted.
Both that read-only check and a normal invocation reported **23 uploaded
files, zero errors**, and sent no success notification.

```powershell
$env:PYTHONPATH = "$(Get-Location);$(Join-Path (Get-Location) 'src')"
python -m pytest tests\test_aws_backup_monitor.py tests\test_backup_cli.py -q
```

---

## 1. Container Registry (ECR) Setup

Create a private repository and push your backup Docker image to AWS ECR.

```bash
# 1. Create the repository
aws ecr create-repository --repository-name onedrive-backup-task

# 2. Login (Replace <account_id> and <region>)
aws ecr get-login-password --region <region> | \
  docker login --username AWS --password-stdin <account_id>.dkr.ecr.<region>.amazonaws.com

# 3. Build, Tag, and Push
# (Replace <account_id> and <region> in the tag)
docker build -t onedrive-backup-task:latest .
docker tag onedrive-backup-task:latest <account_id>.dkr.ecr.<region>.amazonaws.com/onedrive-backup-task:latest
docker push <account_id>.dkr.ecr.<region>.amazonaws.com/onedrive-backup-task:latest
```

---

## 2. Infrastructure Roles (IAM)

The system requires specific permissions for the container to execute and for the scheduler to trigger tasks.

### A. ECS Task Execution Role

Allows ECS to pull the image from ECR and stream logs to CloudWatch.

```bash
aws iam create-role --role-name OneDriveTaskExecutionRole --assume-role-policy-document ' {
  "Version": "2012-10-17",
  "Statement": [{
    "Effect": "Allow",
    "Principal": {"Service": "ecs-tasks.amazonaws.com"},
    "Action": "sts:AssumeRole"
  }]
}'
```

### B. Scheduler Role

Allows EventBridge to start tasks on your behalf.

```bash
aws iam create-role --role-name OneDriveSchedulerRole --assume-role-policy-document ' {
  "Version": "2012-10-17",
  "Statement": [{
    "Effect": "Allow",
    "Principal": {"Service": "scheduler.amazonaws.com"},
    "Action": "sts:AssumeRole"
  }]
}'
```

---

## 3. ECS Cluster & Logging

```bash
# Create the Log Group for troubleshooting
aws logs create-log-group --log-group-name "/ecs/onedrive-backup"

# Create the Cluster
aws ecs create-cluster --cluster-name onedrive-backup-cluster

# Configure FARGATE_SPOT as the default capacity provider
aws ecs put-cluster-capacity-providers \
  --cluster onedrive-backup-cluster \
  --capacity-providers FARGATE FARGATE_SPOT \
  --default-capacity-provider-strategy capacityProvider=FARGATE_SPOT,weight=1
```

---

## 4. Task Definition

Registers the container details (optimized for 256 CPU / 512 MB RAM).

```bash
aws ecs register-task-definition --family onedrive-backup-task \
  --requires-compatibilities FARGATE \
  --network-mode awsvpc \
  --cpu "256" \
  --memory "512" \
  --execution-role-arn arn:aws:iam::<account_id>:role/OneDriveTaskExecutionRole \
  --container-definitions '[{
    "name": "backup-container",
    "image": "<account_id>.dkr.ecr.<region>.amazonaws.com/onedrive-backup-task:latest",
    "essential": true,
    "logConfiguration": {
      "logDriver": "awslogs",
      "options": {
        "awslogs-group": "/ecs/onedrive-backup",
        "awslogs-region": "<region>",
        "awslogs-stream-prefix": "ecs"
      }
    }
  }]'
```

---

## 5. Daily Schedule (EventBridge)

This triggers at 02:00 AM (Jerusalem Time) with a 4-hour flexible window. This window allows AWS to wait for available Spot capacity, significantly reducing the chance of "Capacity Unavailable" errors.

```bash
aws scheduler create-schedule --name "OneDriveDailyBackup" \
  --schedule-expression "cron(0 2 * * ? *)" \
  --schedule-expression-timezone "Asia/Jerusalem" \
  --flexible-time-window Mode=FLEXIBLE,MaximumWindowInMinutes=240 \
  --target '{
    "Arn": "arn:aws:ecs:<region>:<account_id>:cluster/onedrive-backup-cluster",
    "RoleArn": "arn:aws:iam::<account_id>:role/OneDriveSchedulerRole",
    "RetryPolicy": {"MaximumRetryAttempts": 0},
    "EcsParameters": {
      "TaskDefinitionArn": "arn:aws:ecs:<region>:<account_id>:task-definition/onedrive-backup-task",
      "TaskCount": 1,
      "CapacityProviderStrategy": [{"capacityProvider": "FARGATE_SPOT", "weight": 1}],
      "NetworkConfiguration": {
        "awsvpcConfiguration": {
          "Subnets": ["<subnet_id>"],
          "AssignPublicIp": "ENABLED"
        }
      }
    }
  }'
```

---

## 6. Cost Estimation & Regional Optimization

| Component         | Usage Detail                                 | Estimated Monthly Cost |
| ----------------- | -------------------------------------------- | ---------------------- |
| S3 Storage        | 2 TB in Glacier Instant Retrieval           | ~$8.00 - $10.00        |
| Compute (Fargate) | ~1hr Daily Run (0.25 vCPU / 0.5 GB RAM)      | ~$0.11                 |
| Data Transfer     | ECS Task to S3 (Same Region)                 | $0.00 (FREE)           |
| **Total**         |                                              | **~$10.11 / Month**    |

These estimates exclude S3 request and data retrieval charges. Full metadata
scans are not free; see [Glacier access-cost safety](#glacier-storage-and-access-cost-safety).

**The "Same-Region" Rule:**

- Ensure your S3 Bucket and ECS Cluster are in the same region (e.g., `us-east-1`).
- Data transfer between ECS and S3 in the same region is free of charge.
- Cross-region transfer incurs $0.02/GB. For 100 GB monthly sync, that's $2.00/month extra.
- Same-region transfers are faster and reduce compute costs.

---

## 7. Monitoring CLI Tools

Add this function to your `~/.bashrc` for quick cost health checks:

```bash
onedrive-cost() {
  echo "Service Costs breakdown (Last 30 Days):"
  aws ce get-cost-and-usage \
    --time-period Start=$(date -d "30 days ago" +%Y-%m-%d),End=$(date +%Y-%m-%d) \
    --granularity MONTHLY \
    --metrics "UnblendedCost" \
    --group-by Type=DIMENSION,Key=SERVICE \
    --query "ResultsByTime[0].Groups[?Metrics.UnblendedCost.Amount!=\`0\`].[Keys[0], Metrics.UnblendedCost.Amount]" \
    --output table
}
```

---

## Manual Trigger (Emergency Backup)

If you need to run the backup immediately outside of the schedule:

```bash
aws ecs run-task \
  --cluster onedrive-backup-cluster \
  --task-definition onedrive-backup-task \
  --capacity-provider-strategy capacityProvider=FARGATE_SPOT,weight=1 \
  --network-configuration "awsvpcConfiguration={subnets=[<subnet_id>],assignPublicIp=ENABLED}"
```

---

## Notes

- Replace all `<account_id>`, `<region>`, and `<subnet_id>` placeholders with your actual AWS values.
- For large-scale or production deployments, review AWS best practices for IAM, VPC, and S3 security.
- For more details, see the official AWS documentation for each service referenced above.
