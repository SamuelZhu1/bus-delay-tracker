# Lets GitHub Actions in this one repo assume AWS roles with short-lived OIDC tokens,
# so no AWS keys are stored in GitHub. Three roles: one pushes images from main, one runs
# read-only terraform plan on pull requests, one runs the scheduled dbt build on
# Databricks (reads the raw lake, writes the rebuilt route_stats after a passing build).
variable "name" { type = string }
variable "github_repo" {
  description = "owner/name"
  type        = string
}
variable "ecr_repository_arn" { type = string }
variable "state_bucket" { type = string }
variable "lock_table" { type = string }
variable "lake_bucket_arn" { type = string }
variable "route_stats_table_arn" { type = string }

resource "aws_iam_openid_connect_provider" "github" {
  url             = "https://token.actions.githubusercontent.com"
  client_id_list  = ["sts.amazonaws.com"]
  thumbprint_list = ["6938fd4d98bab03faadb97b34396831e3780aea1"]
}

data "aws_iam_policy_document" "trust" {
  for_each = {
    push      = ["repo:${var.github_repo}:ref:refs/heads/main"]
    plan      = ["repo:${var.github_repo}:pull_request", "repo:${var.github_repo}:ref:refs/heads/main"]
    analytics = ["repo:${var.github_repo}:ref:refs/heads/main"]
  }
  statement {
    actions = ["sts:AssumeRoleWithWebIdentity"]
    principals {
      type        = "Federated"
      identifiers = [aws_iam_openid_connect_provider.github.arn]
    }
    condition {
      test     = "StringEquals"
      variable = "token.actions.githubusercontent.com:aud"
      values   = ["sts.amazonaws.com"]
    }
    condition {
      test     = "StringLike"
      variable = "token.actions.githubusercontent.com:sub"
      values   = each.value
    }
  }
}

resource "aws_iam_role" "ci" {
  for_each           = data.aws_iam_policy_document.trust
  name               = "${var.name}-gha-${each.key}"
  assume_role_policy = each.value.json
}

resource "aws_iam_role_policy" "push" {
  role = aws_iam_role.ci["push"].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      { Effect = "Allow", Action = ["ecr:GetAuthorizationToken"], Resource = "*" },
      {
        Effect = "Allow"
        Action = ["ecr:BatchCheckLayerAvailability", "ecr:InitiateLayerUpload", "ecr:UploadLayerPart",
        "ecr:CompleteLayerUpload", "ecr:PutImage", "ecr:BatchGetImage", "ecr:DescribeImages"]
        Resource = var.ecr_repository_arn
      },
    ]
  })
}

# plan needs to read everything it manages, plus the state bucket and lock table.
resource "aws_iam_role_policy_attachment" "plan_readonly" {
  role       = aws_iam_role.ci["plan"].name
  policy_arn = "arn:aws:iam::aws:policy/ReadOnlyAccess"
}

resource "aws_iam_role_policy" "plan_state" {
  role = aws_iam_role.ci["plan"].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      { Effect = "Allow", Action = ["s3:GetObject", "s3:ListBucket"], Resource = ["arn:aws:s3:::${var.state_bucket}", "arn:aws:s3:::${var.state_bucket}/*"] },
      { Effect = "Allow", Action = ["dynamodb:GetItem", "dynamodb:PutItem", "dynamodb:DeleteItem"], Resource = "arn:aws:dynamodb:*:*:table/${var.lock_table}" },
    ]
  })
}

resource "aws_iam_role_policy" "analytics" {
  role = aws_iam_role.ci["analytics"].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      { Effect = "Allow", Action = ["s3:ListBucket"], Resource = var.lake_bucket_arn },
      { Effect = "Allow", Action = ["s3:GetObject"], Resource = "${var.lake_bucket_arn}/raw/*" },
      { Effect = "Allow", Action = ["dynamodb:PutItem", "dynamodb:BatchWriteItem"], Resource = var.route_stats_table_arn },
    ]
  })
}

output "analytics_role_arn" { value = aws_iam_role.ci["analytics"].arn }
output "push_role_arn" { value = aws_iam_role.ci["push"].arn }
output "plan_role_arn" { value = aws_iam_role.ci["plan"].arn }
