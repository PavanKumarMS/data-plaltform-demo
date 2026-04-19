# Logging & Monitoring Architecture

This diagram shows how logs flow from the data platform into observability tools, and how CloudWatch alarms route through SNS/SQS to different consumers.

## Architecture Diagram

```mermaid
graph TB
    subgraph sources["Data Platform Sources"]
        EC2["EC2 PySpark<br/>(bronze_to_silver)"]
        GLUE["AWS Glue<br/>(silver_to_gold)"]
        LAMBDA["Lambda<br/>(Query API, Stripe ingest)"]
        ATHENA["Athena<br/>(queries)"]
    end

    subgraph logcollect["Log Collection Layer"]
        SUF["Splunk Universal<br/>Forwarder<br/>(on EC2)"]
        CWL["CloudWatch Logs<br/>(log groups per service)"]
        FH["Kinesis Firehose"]
    end

    subgraph splunk["Centralized Logging"]
        SPLUNK["Splunk HEC<br/>(HTTP Event Collector)"]
        S3LOGS["S3 (long-term<br/>log archive)"]
    end

    subgraph metrics["Metrics & Alarms"]
        CWM["CloudWatch Metrics<br/>(custom + AWS)"]
        CWA["CloudWatch Alarms<br/>P1 / P2 / P3"]
    end

    subgraph notify["Notification Layer"]
        SNS["SNS Topic<br/>(data-platform-alerts)"]
        SQS["SQS Queue<br/>(for dedup/retry)"]
        LAMBDA_NOTIFY["Lambda<br/>(format & route)"]
    end

    subgraph consumers["Notification Consumers"]
        SMS["SMS<br/>(P1 only)"]
        EMAIL["Email<br/>(P2 summary)"]
        SLACK["Slack<br/>(#data-alerts)"]
        TEAMS["MS Teams<br/>(channel webhook)"]
        JIRA["JIRA<br/>(persistent issues)"]
    end

    EC2 -->|file logs| SUF
    GLUE -->|auto| CWL
    LAMBDA -->|auto| CWL
    ATHENA -->|auto| CWL

    SUF -->|HEC protocol| SPLUNK
    CWL -->|subscription filter| FH
    FH -->|HEC| SPLUNK
    FH -->|archive| S3LOGS

    EC2 -.->|custom metrics| CWM
    GLUE -.->|job metrics| CWM
    LAMBDA -.->|invocations/errors| CWM
    CWL -.->|metric filter| CWM

    CWM --> CWA
    CWA -->|triggers| SNS

    SNS -->|direct| SMS
    SNS -->|direct| EMAIL
    SNS -->|HTTPS| LAMBDA_NOTIFY
    SNS -->|durable queue| SQS

    LAMBDA_NOTIFY -->|webhook| SLACK
    LAMBDA_NOTIFY -->|webhook| TEAMS
    SQS -->|dedup + batch| JIRA

    classDef src fill:#1a3a5a,stroke:#2E86AB,color:#fff
    classDef log fill:#5a3a1a,stroke:#ffc107,color:#fff
    classDef met fill:#3a1a3a,stroke:#A23B72,color:#fff
    classDef notif fill:#1a3a1a,stroke:#21c354,color:#fff
    classDef cons fill:#3a1a1a,stroke:#E84855,color:#fff

    class EC2,GLUE,LAMBDA,ATHENA src
    class SUF,CWL,FH,SPLUNK,S3LOGS log
    class CWM,CWA met
    class SNS,SQS,LAMBDA_NOTIFY notif
    class SMS,EMAIL,SLACK,TEAMS,JIRA cons
```

## Log Flow Detail

### From EC2 (PySpark local mode)
```
bronze_to_silver.py → stdout/stderr
                    → /var/log/spark/*.log (file)
                    → Splunk Universal Forwarder
                    → Splunk HEC (real-time)
```

### From AWS managed services (Glue, Lambda, Athena)
```
Service → CloudWatch Logs (auto)
        → Subscription filter matches ERROR, WARN, custom patterns
        → Kinesis Firehose (buffers 60s)
        → Splunk HEC + S3 (archive)
```

## Alarm Flow with Severity

### P1 (Critical — wake someone up)
- Glue job FAILED 3 consecutive runs
- No data in Bronze for > 30 min during business hours
- Athena query scan > 10 GB (cost runaway)
- **Path:** CloudWatch Alarm → SNS → SMS + Slack + JIRA (auto-create)

### P2 (Important — business hours)
- DQ orphan rate > 5%
- Pipeline duration 2x baseline
- Glue job duration anomaly
- **Path:** CloudWatch Alarm → SNS → Slack + Email summary (hourly digest)

### P3 (Track — no immediate action)
- Storage growth > 10%/week
- Cost trending up
- Schema drift detected (new column observed)
- **Path:** CloudWatch Alarm → SNS → JIRA ticket (dedup via SQS)

## Why SQS before JIRA?

Without SQS:
- Flapping alarm creates 50 duplicate JIRA tickets in 5 minutes
- If JIRA API is down, messages are lost

With SQS in between:
- **Dedup** — same alarm fingerprint within 5 min window = 1 ticket
- **Durability** — JIRA down? Messages queue up, replay when back
- **Backoff** — If JIRA rate-limits, SQS handles retry with exponential backoff
- **Visibility** — See pending incidents that haven't been ticketed yet

## Log Types We Produce

| Type | Format | Source | Destination |
|---|---|---|---|
| **Application** | Structured JSON | PySpark, Lambda | Splunk (real-time), S3 (archive) |
| **Pipeline metrics** | Custom CloudWatch metrics | bronze_to_silver.py | CloudWatch Dashboard + Alarms |
| **AWS API audit** | CloudTrail JSON | All AWS API calls | S3 + Splunk (for compliance) |
| **Data access** | Athena query history | Athena workgroup | Splunk (who queried PII) |
| **Infrastructure** | VPC Flow Logs, EC2 metrics | AWS | CloudWatch Logs |
| **Run metadata** | Parquet | bronze_to_silver.py | S3 Silver + queryable via Athena |

## Example: Glue Job Failure Alarm (Terraform)

```hcl
resource "aws_cloudwatch_metric_alarm" "glue_job_failure" {
  alarm_name          = "glue-silver-to-gold-failed"
  comparison_operator = "GreaterThanOrEqualToThreshold"
  evaluation_periods  = 1
  metric_name         = "glue.driver.jvm.heap.usage"
  namespace           = "AWS/Glue"
  period              = 60
  statistic           = "Sum"
  threshold           = 1
  alarm_actions       = [aws_sns_topic.data_platform_alerts.arn]

  dimensions = {
    JobName = "silver-to-gold-etl"
  }
}
```
