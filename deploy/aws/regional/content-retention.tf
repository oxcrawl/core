variable "content_noncurrent_retention_days" {
  description = "Days to retain noncurrent versions in the dedicated regional content bucket. Null leaves lifecycle management with the bucket owner."
  type        = number
  default     = null
  validation {
    condition = var.content_noncurrent_retention_days == null ? true : (
      var.content_noncurrent_retention_days >= 1 &&
      floor(var.content_noncurrent_retention_days) == var.content_noncurrent_retention_days
    )
    error_message = "Content version retention must be a positive whole number of days."
  }
}

data "aws_s3_bucket" "content_retention" {
  count  = var.content_noncurrent_retention_days == null ? 0 : 1
  bucket = var.s3_bucket
}

resource "aws_s3_bucket_lifecycle_configuration" "content_retention" {
  count  = var.content_noncurrent_retention_days == null ? 0 : 1
  bucket = data.aws_s3_bucket.content_retention[0].id

  rule {
    id     = "expire-noncurrent-crawl-content"
    status = "Enabled"
    filter {}

    noncurrent_version_expiration {
      noncurrent_days = var.content_noncurrent_retention_days
    }

    expiration {
      expired_object_delete_marker = true
    }
  }

  lifecycle {
    precondition {
      condition     = var.s3_bucket != var.request_audit_bucket
      error_message = "Content version expiration requires a bucket separate from the request audit archive."
    }
    precondition {
      condition     = data.aws_s3_bucket.content_retention[0].bucket_region == var.region
      error_message = "Manage content version expiration only in the bucket's owning AWS region."
    }
  }
}
