# Alarms for the accuracy API. The Go handler writes one JSON log line per request
# ({"level":"INFO","msg":"request","route_id":"99","status":200,"hours":20,"ms":4.2}),
# so two metric filters turn those lines into metrics without any SDK calls in the handler.
variable "alarm_email" {
  description = "Where alarm emails go; empty = no subscription"
  type        = string
  default     = ""
}

variable "p95_threshold_ms" {
  description = "Alarm when the handler's p95 duration stays above this"
  type        = number
  default     = 250
}

locals {
  metric_namespace = "BusTracker/AccuracyApi"
}

resource "aws_sns_topic" "alarms" {
  name              = "${var.name}-api-alarms"
  kms_master_key_id = "alias/aws/sns"
}

resource "aws_sns_topic_subscription" "email" {
  count     = var.alarm_email == "" ? 0 : 1
  topic_arn = aws_sns_topic.alarms.arn
  protocol  = "email"
  endpoint  = var.alarm_email
}

# 5xx responses: DynamoDB errors and bad route_stats rows. The handler returns these as
# a normal response, so Lambda's own Errors metric never sees them.
resource "aws_cloudwatch_log_metric_filter" "server_errors" {
  name           = "${var.name}-api-5xx"
  log_group_name = aws_cloudwatch_log_group.api.name
  pattern        = "{ $.msg = \"request\" && $.status >= 500 }"
  metric_transformation {
    name          = "ServerErrors"
    namespace     = local.metric_namespace
    value         = "1"
    default_value = "0"
    unit          = "Count"
  }
}

# Time spent in the handler per request, for a dashboard by route if needed.
resource "aws_cloudwatch_log_metric_filter" "handler_ms" {
  name           = "${var.name}-api-handler-ms"
  log_group_name = aws_cloudwatch_log_group.api.name
  pattern        = "{ $.msg = \"request\" }"
  metric_transformation {
    name      = "HandlerMs"
    namespace = local.metric_namespace
    value     = "$.ms"
    unit      = "Milliseconds"
  }
}

resource "aws_cloudwatch_metric_alarm" "server_errors" {
  alarm_name          = "${var.name}-api-5xx"
  alarm_description   = "3+ responses with status >= 500 in 5 minutes (DynamoDB failing or a bad route_stats row)"
  namespace           = local.metric_namespace
  metric_name         = "ServerErrors"
  statistic           = "Sum"
  period              = 300
  evaluation_periods  = 1
  threshold           = 3
  comparison_operator = "GreaterThanOrEqualToThreshold"
  treat_missing_data  = "notBreaching"
  actions_enabled     = true
  alarm_actions       = [aws_sns_topic.alarms.arn]
  ok_actions          = [aws_sns_topic.alarms.arn]
}

# Crashes and timeouts: the runtime itself failed, so there is no log line to count.
resource "aws_cloudwatch_metric_alarm" "lambda_errors" {
  alarm_name          = "${var.name}-api-lambda-errors"
  alarm_description   = "The accuracy Lambda crashed or timed out"
  namespace           = "AWS/Lambda"
  metric_name         = "Errors"
  dimensions          = { FunctionName = aws_lambda_function.api.function_name }
  statistic           = "Sum"
  period              = 300
  evaluation_periods  = 1
  threshold           = 1
  comparison_operator = "GreaterThanOrEqualToThreshold"
  treat_missing_data  = "notBreaching"
  actions_enabled     = true
  alarm_actions       = [aws_sns_topic.alarms.arn]
}

# Slow responses: p95 of Lambda Duration (handler time; cold start init is reported
# separately as Init Duration, so a burst of cold starts doesn't trip this).
resource "aws_cloudwatch_metric_alarm" "p95_duration" {
  alarm_name          = "${var.name}-api-p95-duration"
  alarm_description   = "p95 handler duration above ${var.p95_threshold_ms} ms for 15 minutes"
  namespace           = "AWS/Lambda"
  metric_name         = "Duration"
  dimensions          = { FunctionName = aws_lambda_function.api.function_name }
  extended_statistic  = "p95"
  period              = 300
  evaluation_periods  = 3
  datapoints_to_alarm = 3
  threshold           = var.p95_threshold_ms
  comparison_operator = "GreaterThanThreshold"
  treat_missing_data  = "notBreaching"
  actions_enabled     = true
  alarm_actions       = [aws_sns_topic.alarms.arn]
  ok_actions          = [aws_sns_topic.alarms.arn]
}
