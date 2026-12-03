output "cluster_name" { value = module.cluster.cluster_name }
output "kubeconfig_command" { value = "aws eks update-kubeconfig --region ${var.region} --name ${module.cluster.cluster_name}" }
output "ecr_repository_url" { value = module.data.ecr_repository_url }
output "api_url" { value = module.api.url }
output "gha_push_role_arn" { value = module.ci.push_role_arn }
output "gha_plan_role_arn" { value = module.ci.plan_role_arn }
