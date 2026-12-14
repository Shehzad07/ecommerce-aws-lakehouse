output "s3_bucket_name" {
  description = "Provisioned S3 Data Lake bucket name"
  value       = aws_s3_bucket.data_lake.bucket
}

output "glue_database_name" {
  description = "Provisioned AWS Glue Catalog database"
  value       = aws_glue_catalog_database.lakehouse_db.name
}