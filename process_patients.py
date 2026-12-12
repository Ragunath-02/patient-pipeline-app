import json
import logging
import os
import sys
from datetime import datetime, timezone

import boto3
from boto3.exceptions import S3UploadFailedError
from botocore.exceptions import BotoCoreError, ClientError
import pandas as pd

# Configure structured logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)]
)
logger = logging.getLogger("patient-processor")

REQUIRED_COLUMNS = [
    "Patient_ID", "Full_Name", "Age", "Department",
    "Billing_Amount_USD", "Status", "Risk_Level"
]


def upload_outputs_to_s3(output_dir: str = "processed_output") -> None:
    bucket_name = os.getenv("S3_BUCKET_NAME")
    aws_region = os.getenv("AWS_REGION", "us-east-2")

    if not bucket_name:
        logger.info("S3_BUCKET_NAME not set; skipping S3 upload.")
        return

    s3_client = boto3.client("s3", region_name=aws_region)
    files_to_upload = ["cleaned_patients.csv", "metrics_report.json"]

    for filename in files_to_upload:
        local_path = os.path.join(output_dir, filename)
        if not os.path.exists(local_path):
            logger.warning(f"{local_path} not found, skipping.")
            continue

        s3_key = f"processed_output/{filename}"
        try:
            s3_client.upload_file(local_path, bucket_name, s3_key)
            logger.info(f"Uploaded {local_path} -> s3://{bucket_name}/{s3_key}")
        except (BotoCoreError, ClientError, S3UploadFailedError) as e:
            logger.error(f"Failed to upload {local_path} to S3: {e}")
            raise


def process_file(file_path: str, output_dir: str = "processed_output") -> dict:
    start_time = datetime.now(timezone.utc)
    logger.info(f"Starting processing for file: {file_path}")

    if not os.path.exists(file_path):
        logger.error(f"File not found: {file_path}")
        sys.exit(1)

    # 1. Read the first sheet (Patient_Data)
    df = pd.read_excel(file_path, sheet_name="Patient_Data")
    total_rows = len(df)
    logger.info(f"Loaded {total_rows} patient records.")

    # 2. Validate schema
    missing_cols = [col for col in REQUIRED_COLUMNS if col not in df.columns]
    if missing_cols:
        logger.error(f"Schema validation failed. Missing columns: {missing_cols}")
        sys.exit(1)

    # 3. Basic cleaning & PII masking (mask Full_Name for compliance)
    df["Billing_Amount_USD"] = pd.to_numeric(df["Billing_Amount_USD"], errors="coerce").fillna(0.0)
    df["Full_Name"] = "REDACTED"

    # 4. Compute key metrics
    high_risk_count = int((df["Risk_Level"] == "High").sum())
    admitted_count = int((df["Status"] == "Admitted").sum())
    total_billing = round(float(df["Billing_Amount_USD"].sum()), 2)

    dept_summary = (
        df.groupby("Department")
        .agg(
            patient_count=("Patient_ID", "count"),
            total_billing=("Billing_Amount_USD", "sum"),
            high_risk_patients=("Risk_Level", lambda x: (x == "High").sum())
        )
        .reset_index()
    )
    dept_summary["total_billing"] = dept_summary["total_billing"].round(2)

    # 5. Save cleaned data & summary report locally
    os.makedirs(output_dir, exist_ok=True)
    cleaned_csv_path = os.path.join(output_dir, "cleaned_patients.csv")
    df.to_csv(cleaned_csv_path, index=False)

    duration_sec = round((datetime.now(timezone.utc) - start_time).total_seconds(), 3)

    metrics = {
        "status": "SUCCESS",
        "source_file": os.path.basename(file_path),
        "records_processed": total_rows,
        "high_risk_patients": high_risk_count,
        "currently_admitted": admitted_count,
        "total_billing_usd": total_billing,
        "processing_duration_seconds": duration_sec,
        "department_breakdown": dept_summary.to_dict(orient="records")
    }

    report_path = os.path.join(output_dir, "metrics_report.json")
    with open(report_path, "w") as f:
        json.dump(metrics, f, indent=2)

    logger.info(f"Processing complete in {duration_sec}s. Cleaned CSV saved to {cleaned_csv_path}")
    logger.info("Metrics Summary:\n" + json.dumps(metrics, indent=2))

    # 6. Upload outputs to S3 if S3_BUCKET_NAME is configured
    upload_outputs_to_s3(output_dir)

    return metrics


if __name__ == "__main__":
    # Allow passing file path via environment variable or CLI argument
    input_file = os.getenv("INPUT_FILE", "sample_patient_data.xlsx")
    if len(sys.argv) > 1:
        input_file = sys.argv[1]
    process_file(input_file)