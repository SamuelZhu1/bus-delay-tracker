# Raw data lake for the dbt models: the lake-loader pod writes every Kafka record here as
# Parquet (raw/<topic>/dt=/hour=/p<partition>-<first offset>.parquet) and never updates it.
data "aws_caller_identity" "me" {}

resource "aws_s3_bucket" "lake" {
  bucket        = "${var.name}-lake-${data.aws_caller_identity.me.account_id}"
  force_destroy = true # simulated + one week of live data; destroyed with the stack
}

# A crash replay overwrites a file under the same key; versioning keeps the old copy a week.
resource "aws_s3_bucket_versioning" "lake" {
  bucket = aws_s3_bucket.lake.id
  versioning_configuration { status = "Enabled" }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id
  rule {
    apply_server_side_encryption_by_default { sse_algorithm = "AES256" }
  }
}

resource "aws_s3_bucket_public_access_block" "lake" {
  bucket                  = aws_s3_bucket.lake.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_lifecycle_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id
  rule {
    id     = "old-versions-and-uploads"
    status = "Enabled"
    filter {}
    noncurrent_version_expiration { noncurrent_days = 7 }
    abort_incomplete_multipart_upload { days_after_initiation = 1 }
  }
}

resource "aws_iam_role" "lake_loader" {
  name               = "${var.name}-lake-loader"
  assume_role_policy = data.aws_iam_policy_document.pod_identity_trust.json
}

# Write-only, and only under raw/: the loader can't read, list or delete anything.
resource "aws_iam_role_policy" "lake_loader" {
  role = aws_iam_role.lake_loader.id
  policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Action = ["s3:PutObject"], Resource = "${aws_s3_bucket.lake.arn}/raw/*" }]
  })
}

resource "aws_eks_pod_identity_association" "lake_loader" {
  cluster_name    = var.cluster_name
  namespace       = "pipeline"
  service_account = "lake-loader"
  role_arn        = aws_iam_role.lake_loader.arn
}

output "lake_bucket" { value = aws_s3_bucket.lake.bucket }
output "lake_bucket_arn" { value = aws_s3_bucket.lake.arn }
