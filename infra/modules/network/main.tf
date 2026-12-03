# VPC with nodes in private subnets across two AZs. One NAT gateway (not one per AZ) to
# keep the bill down; S3 and DynamoDB go through free gateway endpoints instead of the NAT.
variable "name" { type = string }
variable "cidr" {
  type    = string
  default = "10.0.0.0/16"
}

variable "az_suffixes" {
  description = "Two AZs, fixed so a new AZ in the region never reshuffles the subnets"
  type        = list(string)
  default     = ["a", "b"]
}

locals {
  azs = [for s in var.az_suffixes : "${data.aws_region.current.name}${s}"]
}

module "vpc" {
  source  = "terraform-aws-modules/vpc/aws"
  version = "~> 5.16"

  name            = var.name
  cidr            = var.cidr
  azs             = local.azs
  private_subnets = [for i, _ in local.azs : cidrsubnet(var.cidr, 4, i)]
  public_subnets  = [for i, _ in local.azs : cidrsubnet(var.cidr, 8, 48 + i)]

  enable_nat_gateway   = true
  single_nat_gateway   = true
  enable_dns_hostnames = true

  public_subnet_tags  = { "kubernetes.io/role/elb" = 1 }
  private_subnet_tags = { "kubernetes.io/role/internal-elb" = 1 }
}

resource "aws_vpc_endpoint" "gateway" {
  for_each          = toset(["s3", "dynamodb"])
  vpc_id            = module.vpc.vpc_id
  service_name      = "com.amazonaws.${data.aws_region.current.name}.${each.key}"
  vpc_endpoint_type = "Gateway"
  route_table_ids   = module.vpc.private_route_table_ids
}

data "aws_region" "current" {}

output "vpc_id" { value = module.vpc.vpc_id }
output "private_subnets" { value = module.vpc.private_subnets }
