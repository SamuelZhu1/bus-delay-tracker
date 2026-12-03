terraform {
  required_version = ">= 1.9"
  required_providers {
    aws        = { source = "hashicorp/aws", version = "~> 5.80" }
    kubernetes = { source = "hashicorp/kubernetes", version = "~> 2.35" }
    helm       = { source = "hashicorp/helm", version = "~> 2.16" }
    archive    = { source = "hashicorp/archive", version = "~> 2.7" }
  }
  # Bucket name holds the account id, so it's passed at init time:
  #   terraform init -backend-config=backend.hcl
  backend "s3" {
    key            = "live/terraform.tfstate"
    dynamodb_table = "bus-tracker-tflock"
    encrypt        = true
  }
}
