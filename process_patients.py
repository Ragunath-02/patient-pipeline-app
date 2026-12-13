import json
import logging
import os
import sys
import time
from datetime import datetime, timezone

import boto3
from boto3.exceptions import S3UploadFailedError
from botocore.exceptions import BotoCoreError, ClientError
import pandas as pd
from prometheus_client import CollectorRegistry, Gauge, push_to_gateway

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


def push_metrics_to_gateway(
    status: int,
    records_processed: int = 0,
    high_risk_patients: int = 0,
    total_billing_usd: float = 0.0,
    duration_seconds: float = 0.0,
) -> None:
    pushgateway_url = os.getenv("PUSHGATEWAY_URL")
    if not pushgateway_url:
        logger.info("PUSHGATEWAY_URL not set; skipping Prometheus metrics push.")
        return

    registry = CollectorRegistry()

    g_status = Gauge(
        "patient_pipeline_last_run_status",
        "Status of the last pipeline run (1 = success, 0 = failure)",
        registry=registry,
    )
    g_records = Gauge(
        "patient_pipeline_records_processed",
        "Total patient records processed in the last run",
        registry=registry,
    )
    g_high_risk = Gauge(
        "patient_pipeline_high_risk_patients",
        "Count of High risk patients in the last run",
        registry=registry,
    )
    g_billing = Gauge(
        "patient_pipeline_total_billing_usd",
        "Total billing amount in USD processed in the last run",
        registry=registry,
    )
    g_duration = Gauge(
        "patient_pipeline_processing_duration_seconds",
        "Execution duration of the pipeline run in seconds",
        registry=registry,
    )
    g_last_run_ts = Gauge(
        "patient_pipeline_last_run_timestamp_seconds",
        "Unix timestamp of the last pipeline execution",
        registry=registry,
    )

    g_status.set(status)
    g_records.set(records_processed)
    g_high_risk.set(high_risk_patients)
    g_billing.set(total_billing_usd)
    g_duration.set(duration_seconds)
    g_last_run_ts.set(time.time())

    try:
        push_to_gateway(
            pushgateway_url,
            job="patient_data_pipeline",
            registry=registry,
        )
        logger.info(f"Pushed pipeline metrics to Pushgateway at {pushgateway_url} (status={status})")
    except Exception as e:
        logger.error(f"Failed to push metrics to Pushgateway: {e}")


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

    try:
        if not os.path.exists(file_path):
            raise FileNotFoundError(f"File not found: {file_path}")

        # 1. Read the first sheet (Patient_Data)
        df = pd.read_excel(file_path, sheet_name="Patient_Data")
        total_rows = len(df)
        logger.info(f"Loaded {total_rows} patient records.")

        # 2. Validate schema
        missing_cols = [col for col in REQUIRED_COLUMNS if col not in df.columns]
        if missing_cols:
            raise ValueError(f"Schema validation failed. Missing columns: {missing_cols}")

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

        # 6. Upload outputs to S3
        upload_outputs_to_s3(output_dir)

        # 7. Push success telemetry to Prometheus Pushgateway
        push_metrics_to_gateway(
            status=1,
            records_processed=total_rows,
            high_risk_patients=high_risk_count,
            total_billing_usd=total_billing,
            duration_seconds=duration_sec,
        )

        return metrics

    except Exception as e:
        duration_sec = round((datetime.now(timezone.utc) - start_time).total_seconds(), 3)
        logger.error(f"Pipeline execution failed: {e}")
        push_metrics_to_gateway(status=0, duration_seconds=duration_sec)
        sys.exit(1)


if __name__ == "__main__":
    input_file = os.getenv("INPUT_FILE", "sample_patient_data.xlsx")
    if len(sys.argv) > 1:
        input_file = sys.argv[1]
    process_file(input_file)