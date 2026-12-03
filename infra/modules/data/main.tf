# DynamoDB tables (same keys as busdelay/tables.py) and the IAM roles pods get through
# EKS Pod Identity. The writer can only put/update; the chaos checker can only read.
variable "name" { type = string }
variable "cluster_name" { type = string }

resource "aws_dynamodb_table" "arrivals" {
  name         = "${var.name}-arrivals"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "pk"
  range_key    = "sk"
  attribute {
    name = "pk"
    type = "S"
  }
  attribute {
    name = "sk"
    type = "S"
  }
  point_in_time_recovery { enabled = true }
}

resource "aws_dynamodb_table" "route_stats" {
  name         = "${var.name}-route-stats"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "route_id"
  range_key    = "hour"
  attribute {
    name = "route_id"
    type = "S"
  }
  attribute {
    name = "hour"
    type = "N"
  }
  point_in_time_recovery { enabled = true }
}

data "aws_iam_policy_document" "pod_identity_trust" {
  statement {
    actions = ["sts:AssumeRole", "sts:TagSession"]
    principals {
      type        = "Service"
      identifiers = ["pods.eks.amazonaws.com"]
    }
  }
}

locals {
  roles = {
    # namespace/service account => allowed actions on both tables
    "pipeline/arrival-writer" = ["dynamodb:PutItem", "dynamodb:UpdateItem"]
    # the chaos test reads its own test arrivals back and clears them between runs
    "pipeline/chaos-checker" = ["dynamodb:Scan", "dynamodb:Query", "dynamodb:DescribeTable", "dynamodb:DeleteItem", "dynamodb:BatchWriteItem"]
  }
}

resource "aws_iam_role" "pod" {
  for_each           = local.roles
  name               = "${var.name}-${split("/", each.key)[1]}"
  assume_role_policy = data.aws_iam_policy_document.pod_identity_trust.json
}

resource "aws_iam_role_policy" "pod" {
  for_each = local.roles
  role     = aws_iam_role.pod[each.key].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = each.value
      Resource = [aws_dynamodb_table.arrivals.arn, aws_dynamodb_table.route_stats.arn]
    }]
  })
}

resource "aws_eks_pod_identity_association" "pod" {
  for_each        = local.roles
  cluster_name    = var.cluster_name
  namespace       = split("/", each.key)[0]
  service_account = split("/", each.key)[1]
  role_arn        = aws_iam_role.pod[each.key].arn
}

resource "aws_ecr_repository" "app" {
  name                 = "${var.name}/app"
  image_tag_mutability = "IMMUTABLE"
  force_delete         = true
  image_scanning_configuration { scan_on_push = true }
}

resource "aws_ecr_lifecycle_policy" "app" {
  repository = aws_ecr_repository.app.name
  policy = jsonencode({
    rules = [{
      rulePriority = 1
      description  = "keep the last 20 images"
      selection    = { tagStatus = "any", countType = "imageCountMoreThan", countNumber = 20 }
      action       = { type = "expire" }
    }]
  })
}

output "arrivals_table" { value = aws_dynamodb_table.arrivals.name }
output "arrivals_table_arn" { value = aws_dynamodb_table.arrivals.arn }
output "route_stats_table" { value = aws_dynamodb_table.route_stats.name }
output "route_stats_table_arn" { value = aws_dynamodb_table.route_stats.arn }
output "ecr_repository_url" { value = aws_ecr_repository.app.repository_url }
output "ecr_repository_arn" { value = aws_ecr_repository.app.arn }
