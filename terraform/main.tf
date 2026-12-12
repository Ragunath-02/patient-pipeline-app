terraform {
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

provider "aws" {
  region = "us-east-2"
}

resource "aws_s3_bucket" "patient_data" {
  bucket        = "ragu-terraform-test"
  force_destroy = true

  tags = {
    Project     = "patient-pipeline-app"
    Environment = "dev"
  }
}

resource "aws_s3_bucket_public_access_block" "patient_data_block" {
  bucket = aws_s3_bucket.patient_data.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "patient_data_enc" {
  bucket = aws_s3_bucket.patient_data.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}