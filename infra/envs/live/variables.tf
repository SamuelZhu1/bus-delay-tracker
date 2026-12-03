variable "region" {
  type    = string
  default = "ca-central-1"
}

variable "name" {
  type    = string
  default = "bus-tracker"
}

variable "kubernetes_version" {
  type    = string
  default = "1.35"
}

variable "github_repo" {
  type    = string
  default = "SamuelZhu1/bus-delay-tracker"
}

variable "git_revision" {
  description = "Branch Argo CD follows"
  type        = string
  default     = "main"
}

variable "node_instance_types" {
  type    = list(string)
  default = ["t3.medium", "t3a.medium"]
}

variable "node_capacity_type" {
  type    = string
  default = "SPOT"
}

variable "node_min" {
  type    = number
  default = 2
}

variable "node_max" {
  type    = number
  default = 4
}

variable "node_desired" {
  type    = number
  default = 3
}

variable "admin_role_arns" {
  description = "Extra IAM roles mapped to cluster-admin (the identity running apply always is)"
  type        = list(string)
  default     = []
}

variable "viewer_role_arns" {
  type    = list(string)
  default = []
}

variable "translink_api_key" {
  description = "From developer.translink.ca; pass with TF_VAR_translink_api_key, never commit it"
  type        = string
  sensitive   = true
}

variable "budget_email" {
  description = "Gets the AWS Budgets alert"
  type        = string
}

variable "monthly_budget_usd" {
  type    = number
  default = 160
}

variable "state_bucket" {
  description = "From the bootstrap stack output (for the CI plan role)"
  type        = string
}

variable "argocd_chart_version" {
  type    = string
  default = "10.20.4"
}

variable "argocd_apps_chart_version" {
  type    = string
  default = "2.0.10"
}
