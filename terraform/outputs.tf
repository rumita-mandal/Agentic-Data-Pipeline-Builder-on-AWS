output "bucket_names" {
  value = { for k, b in aws_s3_bucket.zone : k => b.bucket }
}

output "glue_database" {
  value = aws_glue_catalog_database.lake.name
}

output "athena_workgroup" {
  value = aws_athena_workgroup.main.name
}

output "pipeline_role_arn" {
  value = aws_iam_role.pipeline.arn
}
