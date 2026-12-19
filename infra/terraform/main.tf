# Provisions the dispatcher's AWS resources: the task queue, its dead-letter
# queue, the idempotency ledger, an alarm on the DLQ, and a least-privilege
# policy for the services. Runs against real AWS (`terraform`) or LocalStack
# (`tflocal`) unchanged.
#
# Every default below mirrors dispatcher/config.py and dispatcher/infra.py.
# The code reads the same values from environment variables, so change both
# together (k8s/config-local.yaml holds the Kubernetes side).
terraform {
  required_version = ">= 1.6"
  required_providers {
    aws = { source = "hashicorp/aws", version = "~> 5.0" }
  }
}

provider "aws" {
  region = var.region
}

variable "region" {
  type    = string
  default = "us-east-1"
}

variable "task_queue_name" {
  description = "TASK_QUEUE_NAME in the services"
  type        = string
  default     = "pick-tasks"
}

variable "dlq_name" {
  description = "DLQ_NAME in the services"
  type        = string
  default     = "pick-tasks-dlq"
}

variable "ledger_table" {
  description = "LEDGER_TABLE in the services"
  type        = string
  default     = "task-ledger"
}

variable "visibility_timeout_s" {
  description = "Workers don't set a visibility timeout when receiving, so this queue default is what they get. Keep it equal to the ledger lease (LEASE_S)."
  type        = number
  default     = 30
}

variable "max_receive_count" {
  description = "Attempts before a task is dead-lettered. The load test's expected DLQ count (tasks x failure_rate^n) assumes 3."
  type        = number
  default     = 3
}

variable "metrics_namespace" {
  description = "METRICS_NAMESPACE in the services"
  type        = string
  default     = "WarehouseDispatcher"
}

resource "aws_sqs_queue" "dlq" {
  name                      = var.dlq_name
  message_retention_seconds = 1209600 # 14 days, time to inspect and redrive
}

resource "aws_sqs_queue" "tasks" {
  name                       = var.task_queue_name
  visibility_timeout_seconds = var.visibility_timeout_s
  receive_wait_time_seconds  = 20 # long polling: fewer empty receives, lower cost
  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.dlq.arn
    maxReceiveCount     = var.max_receive_count
  })
}

resource "aws_dynamodb_table" "ledger" {
  name         = var.ledger_table
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "task_id" # dispatcher/ledger.py keys every row by task_id

  attribute {
    name = "task_id"
    type = "S"
  }
}

# Fires as soon as any task lands in the dead-letter queue. Free tier covers
# 10 alarms. Add `alarm_actions` with an SNS topic to get an email.
resource "aws_cloudwatch_metric_alarm" "dlq_not_empty" {
  alarm_name          = "${var.dlq_name}-not-empty"
  alarm_description   = "A pick task failed ${var.max_receive_count} times and needs a human."
  namespace           = "AWS/SQS"
  metric_name         = "ApproximateNumberOfMessagesVisible"
  dimensions          = { QueueName = aws_sqs_queue.dlq.name }
  statistic           = "Maximum"
  period              = 60
  evaluation_periods  = 1
  threshold           = 0
  comparison_operator = "GreaterThanThreshold"
  treat_missing_data  = "notBreaching"
}

# Least privilege for the two services: exactly the calls they make, nothing
# for setup or tests (creating tables, scanning, purging), which run as an
# admin. Attach it to a role (EKS Pod Identity / IRSA) or to an IAM user you
# create by hand, so no access key ever lands in Terraform state.
resource "aws_iam_policy" "app" {
  name        = "warehouse-dispatcher-app"
  description = "What the order service and robot workers need at runtime"
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "OrderServiceSendsTasks"
        Effect = "Allow"
        # SendMessageBatch is authorised by sqs:SendMessage.
        Action   = ["sqs:SendMessage", "sqs:GetQueueUrl", "sqs:GetQueueAttributes"]
        Resource = [aws_sqs_queue.tasks.arn]
      },
      {
        Sid      = "WorkersConsumeTasks"
        Effect   = "Allow"
        Action   = ["sqs:ReceiveMessage", "sqs:DeleteMessage", "sqs:ChangeMessageVisibility"]
        Resource = [aws_sqs_queue.tasks.arn]
      },
      {
        Sid      = "FloorViewReadsDlqDepth"
        Effect   = "Allow"
        Action   = ["sqs:GetQueueUrl", "sqs:GetQueueAttributes"]
        Resource = [aws_sqs_queue.dlq.arn]
      },
      {
        Sid      = "LedgerClaimAndComplete"
        Effect   = "Allow"
        Action   = ["dynamodb:UpdateItem", "dynamodb:GetItem"]
        Resource = [aws_dynamodb_table.ledger.arn]
      },
      {
        Sid      = "Metrics"
        Effect   = "Allow"
        Action   = ["cloudwatch:PutMetricData"]
        Resource = "*" # PutMetricData has no resource ARN; the condition scopes it
        Condition = {
          StringEquals = { "cloudwatch:namespace" = var.metrics_namespace }
        }
      },
    ]
  })
}

output "task_queue_url" {
  value = aws_sqs_queue.tasks.url
}

output "dlq_url" {
  value = aws_sqs_queue.dlq.url
}

output "ledger_table" {
  value = aws_dynamodb_table.ledger.name
}

output "app_policy_arn" {
  value = aws_iam_policy.app.arn
}
