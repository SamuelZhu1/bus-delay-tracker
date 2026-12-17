provider "aws" {
  region = var.region
  default_tags {
    tags = { project = "bus-tracker", managed-by = "terraform" }
  }
}

module "network" {
  source = "../../modules/network"
  name   = var.name
}

module "cluster" {
  source             = "../../modules/cluster"
  name               = var.name
  kubernetes_version = var.kubernetes_version
  vpc_id             = module.network.vpc_id
  subnet_ids         = module.network.private_subnets
  instance_types     = var.node_instance_types
  capacity_type      = var.node_capacity_type
  node_min           = var.node_min
  node_max           = var.node_max
  node_desired       = var.node_desired
  admin_role_arns    = var.admin_role_arns
  viewer_role_arns   = var.viewer_role_arns
}

module "data" {
  source       = "../../modules/data"
  name         = var.name
  cluster_name = module.cluster.cluster_name
}

module "api" {
  source                = "../../modules/api"
  name                  = var.name
  bootstrap_path        = "${path.root}/../../../lambdas/accuracy/dist/bootstrap"
  alarm_email           = var.budget_email
  route_stats_table     = module.data.route_stats_table
  route_stats_table_arn = module.data.route_stats_table_arn
}

module "ci" {
  source                = "../../modules/ci-oidc"
  name                  = var.name
  github_repo           = var.github_repo
  ecr_repository_arn    = module.data.ecr_repository_arn
  state_bucket          = var.state_bucket
  lock_table            = "bus-tracker-tflock"
  lake_bucket_arn       = module.data.lake_bucket_arn
  route_stats_table_arn = module.data.route_stats_table_arn
}

resource "aws_budgets_budget" "monthly" {
  name         = "${var.name}-monthly"
  budget_type  = "COST"
  limit_amount = tostring(var.monthly_budget_usd)
  limit_unit   = "USD"
  time_unit    = "MONTHLY"

  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = 80
    threshold_type             = "PERCENTAGE"
    notification_type          = "FORECASTED"
    subscriber_email_addresses = [var.budget_email]
  }
  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = 100
    threshold_type             = "PERCENTAGE"
    notification_type          = "ACTUAL"
    subscriber_email_addresses = [var.budget_email]
  }
}

# The CI plan role needs to read what the kubernetes and helm providers manage
# (including the TransLink secret), but can't change anything.
resource "aws_eks_access_entry" "ci_plan" {
  cluster_name  = module.cluster.cluster_name
  principal_arn = module.ci.plan_role_arn
}

resource "aws_eks_access_policy_association" "ci_plan" {
  cluster_name  = module.cluster.cluster_name
  principal_arn = module.ci.plan_role_arn
  policy_arn    = "arn:aws:eks::aws:cluster-access-policy/AmazonEKSAdminViewPolicy"
  access_scope { type = "cluster" }
  depends_on = [aws_eks_access_entry.ci_plan]
}
