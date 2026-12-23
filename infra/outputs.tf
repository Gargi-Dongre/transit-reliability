output "bucket_name" {
  value = aws_s3_bucket.lake.bucket
}

output "glue_database" {
  value = aws_glue_catalog_database.transit.name
}

output "athena_workgroup" {
  value = aws_athena_workgroup.transit.name
}

output "pipeline_user" {
  value = aws_iam_user.pipeline.name
}

output "region" {
  value = var.region
}