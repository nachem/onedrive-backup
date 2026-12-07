"""Deploy the daily backup monitor without changing the backup task."""

import argparse
import json
import re
from pathlib import Path

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError, WaiterError


def build_template() -> dict:
    source = Path(__file__).with_name("aws_backup_monitor.py").read_text(
        encoding="utf-8"
    )

    def sub(value: str) -> dict:
        return {"Fn::Sub": value}

    def ref(value: str) -> dict:
        return {"Ref": value}

    def arn(value: str) -> dict:
        return {"Fn::GetAtt": [value, "Arn"]}

    cluster_arn = (
        "arn:${AWS::Partition}:ecs:${AWS::Region}:${AWS::AccountId}:"
        "cluster/${ClusterName}"
    )
    task_arn = (
        "arn:${AWS::Partition}:ecs:${AWS::Region}:${AWS::AccountId}:"
        "task/${ClusterName}/*"
    )
    backup_logs_arn = (
        "arn:${AWS::Partition}:logs:${AWS::Region}:${AWS::AccountId}:"
        "log-group:${LogGroupName}:*"
    )
    monitor_logs_arn = (
        "arn:${AWS::Partition}:logs:${AWS::Region}:${AWS::AccountId}:"
        "log-group:/aws/lambda/${AWS::StackName}:log-stream:*"
    )
    monitor_alarm_arn = (
        "arn:${AWS::Partition}:cloudwatch:"
        "${AWS::Region}:${AWS::AccountId}:"
        "alarm:${AWS::StackName}-execution-errors"
    )
    return {
        "AWSTemplateFormatVersion": "2010-09-09",
        "Description": "Daily backup alerts and first-of-month health emails.",
        "Parameters": {
            "RecipientEmail": {
                "Type": "String", "NoEcho": True,
                "AllowedPattern": r"[^@\s]+@[^@\s]+\.[^@\s]+",
            },
            "ClusterName": {"Type": "String"},
            "TaskFamily": {"Type": "String"},
            "LogGroupName": {"Type": "String"},
            "ContainerName": {"Type": "String"},
        },
        "Resources": {
            "AlertTopic": {
                "Type": "AWS::SNS::Topic",
                "Properties": {
                    "TopicName": sub("${AWS::StackName}-alerts"),
                },
            },
            "EmailSubscription": {
                "Type": "AWS::SNS::Subscription",
                "Properties": {
                    "Protocol": "email", "Endpoint": ref("RecipientEmail"),
                    "TopicArn": ref("AlertTopic"),
                },
            },
            "AlertTopicPolicy": {
                "Type": "AWS::SNS::TopicPolicy",
                "Properties": {
                    "Topics": [ref("AlertTopic")],
                    "PolicyDocument": {
                        "Version": "2012-10-17",
                        "Statement": [{
                            "Effect": "Allow",
                            "Principal": {
                                "Service": "cloudwatch.amazonaws.com",
                            },
                            "Action": "sns:Publish",
                            "Resource": ref("AlertTopic"),
                            "Condition": {
                                "StringEquals": {
                                    "aws:SourceAccount": ref("AWS::AccountId"),
                                },
                                "ArnEquals": {
                                    "aws:SourceArn": sub(monitor_alarm_arn),
                                },
                            },
                        }],
                    },
                },
            },
            "MonitorLogGroup": {
                "Type": "AWS::Logs::LogGroup",
                "Properties": {
                    "LogGroupName": sub("/aws/lambda/${AWS::StackName}"),
                    "RetentionInDays": 7,
                },
            },
            "MonitorRole": {
                "Type": "AWS::IAM::Role",
                "Properties": {
                    "AssumeRolePolicyDocument": {
                        "Version": "2012-10-17",
                        "Statement": [{
                            "Effect": "Allow",
                            "Principal": {"Service": "lambda.amazonaws.com"},
                            "Action": "sts:AssumeRole",
                        }],
                    },
                    "Policies": [{
                        "PolicyName": "ReadBackupAndSendAlerts",
                        "PolicyDocument": {
                            "Version": "2012-10-17",
                            "Statement": [
                                {
                                    "Effect": "Allow",
                                    "Action": ["ecs:ListTasks"],
                                    "Resource": "*",
                                    "Condition": {
                                        "ArnEquals": {
                                            "ecs:cluster": sub(cluster_arn),
                                        },
                                    },
                                },
                                {
                                    "Effect": "Allow",
                                    "Action": ["ecs:DescribeTasks"],
                                    "Resource": sub(task_arn),
                                },
                                {
                                    "Effect": "Allow",
                                    "Action": [
                                        "logs:DescribeLogStreams",
                                        "logs:FilterLogEvents",
                                        "logs:GetLogEvents",
                                    ],
                                    "Resource": sub(backup_logs_arn),
                                },
                                {
                                    "Effect": "Allow",
                                    "Action": ["sns:Publish"],
                                    "Resource": ref("AlertTopic"),
                                },
                                {
                                    "Effect": "Allow",
                                    "Action": [
                                        "logs:CreateLogStream",
                                        "logs:PutLogEvents",
                                    ],
                                    "Resource": sub(monitor_logs_arn),
                                },
                            ],
                        },
                    }],
                },
            },
            "MonitorFunction": {
                "Type": "AWS::Lambda::Function",
                "DependsOn": "MonitorLogGroup",
                "Properties": {
                    "FunctionName": ref("AWS::StackName"),
                    "Runtime": "python3.12", "Handler": "index.lambda_handler",
                    "Architectures": ["arm64"],
                    "MemorySize": 128, "Timeout": 120,
                    "Role": arn("MonitorRole"),
                    "Code": {"ZipFile": source},
                    "Environment": {
                        "Variables": {
                            "ECS_CLUSTER": ref("ClusterName"),
                            "TASK_FAMILY": ref("TaskFamily"),
                            "BACKUP_LOG_GROUP": ref("LogGroupName"),
                            "BACKUP_CONTAINER": ref("ContainerName"),
                            "MONITOR_TIMEZONE": "Asia/Jerusalem",
                            "ALERT_TOPIC_ARN": ref("AlertTopic"),
                        },
                    },
                },
            },
            "SchedulerRole": {
                "Type": "AWS::IAM::Role",
                "Properties": {
                    "AssumeRolePolicyDocument": {
                        "Version": "2012-10-17",
                        "Statement": [{
                            "Effect": "Allow",
                            "Principal": {
                                "Service": "scheduler.amazonaws.com",
                            },
                            "Action": "sts:AssumeRole",
                            "Condition": {
                                "StringEquals": {
                                    "aws:SourceAccount": ref("AWS::AccountId"),
                                },
                                "ArnEquals": {
                                    "aws:SourceArn": sub(
                                        "arn:${AWS::Partition}:scheduler:"
                                        "${AWS::Region}:${AWS::AccountId}:"
                                        "schedule-group/default"
                                    ),
                                },
                            },
                        }],
                    },
                    "Policies": [{
                        "PolicyName": "InvokeBackupMonitor",
                        "PolicyDocument": {
                            "Version": "2012-10-17",
                            "Statement": [{
                                "Effect": "Allow",
                                "Action": "lambda:InvokeFunction",
                                "Resource": arn("MonitorFunction"),
                            }],
                        },
                    }],
                },
            },
            "MonitorExecutionAlarm": {
                "Type": "AWS::CloudWatch::Alarm",
                "DependsOn": "AlertTopicPolicy",
                "Properties": {
                    "AlarmName": sub("${AWS::StackName}-execution-errors"),
                    "AlarmDescription": (
                        "The daily backup monitor failed or timed out. "
                        "Verify the backup manually."
                    ),
                    "Namespace": "AWS/Lambda", "MetricName": "Errors",
                    "Dimensions": [{
                        "Name": "FunctionName",
                        "Value": ref("MonitorFunction"),
                    }],
                    "Statistic": "Sum", "Period": 3600,
                    "EvaluationPeriods": 1, "Threshold": 1,
                    "ComparisonOperator": "GreaterThanOrEqualToThreshold",
                    "TreatMissingData": "notBreaching",
                    "AlarmActions": [ref("AlertTopic")],
                },
            },
            "DailyCheck": {
                "Type": "AWS::Scheduler::Schedule",
                "Properties": {
                    "Name": sub("${AWS::StackName}-daily"),
                    "Description": "Verify the daily backup at 12:00 Jerusalem time.",
                    "State": "ENABLED",
                    "ScheduleExpression": "cron(0 12 * * ? *)",
                    "ScheduleExpressionTimezone": "Asia/Jerusalem",
                    "FlexibleTimeWindow": {"Mode": "OFF"},
                    "Target": {
                        "Arn": arn("MonitorFunction"),
                        "RoleArn": arn("SchedulerRole"),
                        "Input": "{}",
                        "RetryPolicy": {
                            "MaximumEventAgeInSeconds": 3600,
                            "MaximumRetryAttempts": 2,
                        },
                    },
                },
            },
        },
        "Outputs": {
            "FunctionName": {"Value": ref("MonitorFunction")},
            "AlertTopicArn": {"Value": ref("AlertTopic")},
            "ScheduleName": {"Value": ref("DailyCheck")},
            "SchedulerRoleArn": {"Value": arn("SchedulerRole")},
        },
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--email", required=True)
    parser.add_argument("--expected-account", required=True)
    parser.add_argument("--region", default="us-east-1")
    parser.add_argument("--stack-name", default="bernoulli-backup-monitor")
    parser.add_argument("--cluster", default="bernoulli-cluster")
    parser.add_argument("--task-family", default="bernoulli-backup-task")
    parser.add_argument("--log-group", default="/ecs/bernoulli-backup")
    parser.add_argument("--container", default="bernoulli-backup-container")
    parser.add_argument("--validate-only", action="store_true")
    args = parser.parse_args()
    if not re.fullmatch(r"[^@\s]+@[^@\s]+\.[^@\s]+", args.email):
        parser.error("--email must be an email address.")
    session = boto3.Session(region_name=args.region)
    config = Config(
        connect_timeout=5, read_timeout=15,
        retries={"mode": "standard", "total_max_attempts": 3},
    )
    account = session.client("sts", config=config).get_caller_identity()
    if account["Account"] != args.expected_account:
        raise RuntimeError(
            "AWS CLI account does not match --expected-account."
        )
    cloudformation = session.client("cloudformation", config=config)
    template = json.dumps(build_template())
    if len(template.encode("utf-8")) > 51200:
        raise RuntimeError("The inline CloudFormation template is too large.")
    cloudformation.validate_template(TemplateBody=template)
    if args.validate_only:
        print("Template validated. No resources changed.")
        return
    parameters = {
        "RecipientEmail": args.email, "ClusterName": args.cluster,
        "TaskFamily": args.task_family, "LogGroupName": args.log_group,
        "ContainerName": args.container,
    }
    request = {
        "StackName": args.stack_name, "TemplateBody": template,
        "Parameters": [
            {"ParameterKey": key, "ParameterValue": value}
            for key, value in parameters.items()
        ],
        "Capabilities": ["CAPABILITY_IAM"],
    }
    try:
        cloudformation.describe_stacks(StackName=args.stack_name)
    except ClientError as error:
        if (
            error.response["Error"]["Code"] != "ValidationError"
            or "does not exist" not in error.response["Error"]["Message"]
        ):
            raise
        cloudformation.create_stack(**request)
        waiter = cloudformation.get_waiter("stack_create_complete")
    else:
        try:
            cloudformation.update_stack(**request)
        except ClientError as error:
            if (
                error.response["Error"]["Message"]
                != "No updates are to be performed."
            ):
                raise
            print("Monitoring stack is already up to date.")
            waiter = None
        else:
            waiter = cloudformation.get_waiter("stack_update_complete")
    if waiter is not None:
        try:
            waiter.wait(
                StackName=args.stack_name,
                WaiterConfig={"Delay": 5, "MaxAttempts": 120},
            )
        except WaiterError:
            events = cloudformation.describe_stack_events(
                StackName=args.stack_name,
            )["StackEvents"]
            for event in events[:20]:
                if event["ResourceStatus"].endswith("FAILED"):
                    print(
                        event["LogicalResourceId"],
                        event.get("ResourceStatusReason", "Deployment failed"),
                    )
            raise
    stack = cloudformation.describe_stacks(
        StackName=args.stack_name,
    )["Stacks"][0]
    outputs = {
        output["OutputKey"]: output["OutputValue"]
        for output in stack["Outputs"]
    }
    print(json.dumps(outputs, indent=2))
    print("Confirm the SNS email subscription before expecting alerts.")


if __name__ == "__main__":
    main()
