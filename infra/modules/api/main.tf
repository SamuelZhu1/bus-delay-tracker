# The public read API: GET /routes/{route_id}/accuracy on an HTTP API, backed by a Go
# Lambda (lambdas/accuracy) that only reads route_stats. (The next-bus route needs the
# in-cluster Redis, so it isn't exposed here.) Build the binary first:
#   make -C lambdas/accuracy build      -> lambdas/accuracy/dist/bootstrap (linux/arm64)
variable "name" { type = string }
variable "bootstrap_path" {
  description = "Path to the built Go binary, named bootstrap (provided.al2023 runtime)"
  type        = string
}
variable "route_stats_table" { type = string }
variable "route_stats_table_arn" { type = string }

data "archive_file" "code" {
  type        = "zip"
  source_file = var.bootstrap_path
  output_path = "${path.module}/.build/accuracy.zip"
}

resource "aws_iam_role" "api" {
  name = "${var.name}-api-lambda"
  assume_role_policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Principal = { Service = "lambda.amazonaws.com" }, Action = "sts:AssumeRole" }]
  })
}

resource "aws_iam_role_policy_attachment" "logs" {
  role       = aws_iam_role.api.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole"
}

resource "aws_iam_role_policy" "read_stats" {
  role = aws_iam_role.api.id
  policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Action = ["dynamodb:Query"], Resource = var.route_stats_table_arn }]
  })
}

resource "aws_cloudwatch_log_group" "api" {
  name              = "/aws/lambda/${var.name}-api"
  retention_in_days = 14
}

resource "aws_lambda_function" "api" {
  function_name    = "${var.name}-api"
  role             = aws_iam_role.api.arn
  runtime          = "provided.al2023"
  architectures    = ["arm64"]
  handler          = "bootstrap"
  filename         = data.archive_file.code.output_path
  source_code_hash = data.archive_file.code.output_base64sha256
  timeout          = 10
  memory_size      = 128
  environment {
    variables = { TABLE_ROUTE_STATS = var.route_stats_table }
  }
  depends_on = [aws_cloudwatch_log_group.api]
}

resource "aws_apigatewayv2_api" "http" {
  name          = "${var.name}-api"
  protocol_type = "HTTP"
}

resource "aws_apigatewayv2_integration" "lambda" {
  api_id                 = aws_apigatewayv2_api.http.id
  integration_type       = "AWS_PROXY"
  integration_uri        = aws_lambda_function.api.invoke_arn
  payload_format_version = "2.0"
}

resource "aws_apigatewayv2_route" "accuracy" {
  api_id    = aws_apigatewayv2_api.http.id
  route_key = "GET /routes/{route_id}/accuracy"
  target    = "integrations/${aws_apigatewayv2_integration.lambda.id}"
}

resource "aws_apigatewayv2_stage" "default" {
  api_id      = aws_apigatewayv2_api.http.id
  name        = "$default"
  auto_deploy = true
  default_route_settings {
    throttling_burst_limit = 20
    throttling_rate_limit  = 10
  }
}

resource "aws_lambda_permission" "apigw" {
  statement_id  = "AllowApiGateway"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.api.function_name
  principal     = "apigateway.amazonaws.com"
  source_arn    = "${aws_apigatewayv2_api.http.execution_arn}/*/*"
}

output "url" { value = aws_apigatewayv2_api.http.api_endpoint }
output "function_name" { value = aws_lambda_function.api.function_name }
output "alarm_topic_arn" { value = aws_sns_topic.alarms.arn }
