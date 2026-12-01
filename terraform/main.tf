terraform {
  required_version = ">= 1.5.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

provider "aws" {
  region = var.region
}

data "aws_caller_identity" "current" {}

locals {
  suffix = data.aws_caller_identity.current.account_id
  buckets = {
    raw        = "${var.project}-raw-${local.suffix}"
    curated    = "${var.project}-curated-${local.suffix}"
    quarantine = "${var.project}-quarantine-${local.suffix}"
    athena     = "${var.project}-athena-results-${local.suffix}"
  }
}

resource "aws_s3_bucket" "zone" {
  for_each = local.buckets
  bucket   = each.value
}

resource "aws_s3_bucket_public_access_block" "zone" {
  for_each                = aws_s3_bucket.zone
  bucket                  = each.value.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "zone" {
  for_each = aws_s3_bucket.zone
  bucket   = each.value.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_versioning" "raw" {
  bucket = aws_s3_bucket.zone["raw"].id

  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "expire" {
  for_each = toset(["quarantine", "athena"])
  bucket   = aws_s3_bucket.zone[each.key].id

  rule {
    id     = "expire-old-objects"
    status = "Enabled"

    filter {}

    expiration {
      days = each.key == "athena" ? 7 : 30
    }
  }
}

resource "aws_glue_catalog_database" "lake" {
  name = replace("${var.project}_lake", "-", "_")
}

# Curated trips table. Partitions are discovered with partition projection, so no crawler is needed.
resource "aws_glue_catalog_table" "trips" {
  name          = "trips"
  database_name = aws_glue_catalog_database.lake.name
  table_type    = "EXTERNAL_TABLE"

  parameters = {
    classification                   = "parquet"
    "projection.enabled"             = "true"
    "projection.pickup_date.type"    = "date"
    "projection.pickup_date.range"   = "2025-01-01,NOW"
    "projection.pickup_date.format"  = "yyyy-MM-dd"
    "storage.location.template"      = "s3://${aws_s3_bucket.zone["curated"].bucket}/curated/trips/pickup_date=$${pickup_date}"
  }

  partition_keys {
    name = "pickup_date"
    type = "date"
  }

  storage_descriptor {
    location      = "s3://${aws_s3_bucket.zone["curated"].bucket}/curated/trips/"
    input_format  = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat"

    ser_de_info {
      serialization_library = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
    }

    dynamic "columns" {
      for_each = var.trips_columns
      content {
        name = columns.key
        type = columns.value
      }
    }
  }
}

resource "aws_athena_workgroup" "main" {
  name = "${var.project}-wg"

  configuration {
    enforce_workgroup_configuration = true

    result_configuration {
      output_location = "s3://${aws_s3_bucket.zone["athena"].bucket}/results/"

      encryption_configuration {
        encryption_option = "SSE_S3"
      }
    }
  }
}

# Role the Spark job (Glue / EMR Serverless / EC2) assumes: read raw, write curated and quarantine only.
data "aws_iam_policy_document" "assume" {
  statement {
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["glue.amazonaws.com"]
    }
  }
}

data "aws_iam_policy_document" "pipeline" {
  statement {
    actions   = ["s3:GetObject", "s3:ListBucket"]
    resources = [aws_s3_bucket.zone["raw"].arn, "${aws_s3_bucket.zone["raw"].arn}/*"]
  }

  statement {
    actions = ["s3:PutObject", "s3:GetObject", "s3:DeleteObject", "s3:ListBucket"]
    resources = [
      aws_s3_bucket.zone["curated"].arn, "${aws_s3_bucket.zone["curated"].arn}/*",
      aws_s3_bucket.zone["quarantine"].arn, "${aws_s3_bucket.zone["quarantine"].arn}/*",
    ]
  }
}

resource "aws_iam_role" "pipeline" {
  name               = "${var.project}-pipeline"
  assume_role_policy = data.aws_iam_policy_document.assume.json
}

resource "aws_iam_role_policy" "pipeline" {
  name   = "least-privilege-s3"
  role   = aws_iam_role.pipeline.id
  policy = data.aws_iam_policy_document.pipeline.json
}
