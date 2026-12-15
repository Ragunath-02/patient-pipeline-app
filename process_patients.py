import json
import logging
import os
import sys
import time
from datetime import datetime, timezone
from typing import Optional

import boto3
from boto3.exceptions import S3UploadFailedError
from botocore.config import Config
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

S3_CLIENT_CONFIG = Config(
    connect_timeout=5,
    read_timeout=10,
    retries={"max_attempts": 2, "mode": "standard"},
)


def get_s3_client():
    aws_region = os.getenv("AWS_REGION", "us-east-2")
    return boto3.client("s3", region_name=aws_region, config=S3_CLIENT_CONFIG)


def push_metrics_to_gateway(
    status: int,
    records_processed: int = 0,
    high_risk_patients: int = 0,
    total_billing_usd: float = 0.0,
    duration_seconds: float = 0.0,
    maintenance_hold: int = 0,
) -> None:
    pushgateway_url = os.getenv("PUSHGATEWAY_URL")
    if not pushgateway_url:
        logger.info("[TELEMETRY] PUSHGATEWAY_URL not set; skipping Prometheus metrics push.")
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
    g_hold = Gauge(
        "patient_pipeline_maintenance_hold",
        "1 if pipeline execution is held for a maintenance window, 0 otherwise",
        registry=registry,
    )

    g_status.set(status)
    g_records.set(records_processed)
    g_high_risk.set(high_risk_patients)
    g_billing.set(total_billing_usd)
    g_duration.set(duration_seconds)
    g_last_run_ts.set(time.time())
    g_hold.set(maintenance_hold)

    try:
        push_to_gateway(
            pushgateway_url,
            job="patient_data_pipeline",
            registry=registry,
        )
        logger.info(
            f"[TELEMETRY] Pushed metrics to Pushgateway at {pushgateway_url} "
            f"(status={status}, hold={maintenance_hold})"
        )
    except Exception as e:
        logger.error(f"[TELEMETRY] Failed to push metrics to Pushgateway: {e}")


def download_input_from_s3(s3_key: str, download_dir: str = "raw_input") -> str:
    bucket_name = os.getenv("S3_BUCKET_NAME")
    if not bucket_name:
        raise ValueError("[INGESTION] S3_INPUT_KEY is set, but S3_BUCKET_NAME is missing.")

    os.makedirs(download_dir, exist_ok=True)
    local_filename = os.path.basename(s3_key)
    local_path = os.path.join(download_dir, local_filename)

    s3_client = get_s3_client()
    try:
        logger.info(f"[INGESTION] Downloading s3://{bucket_name}/{s3_key} -> {local_path}")
        s3_client.download_file(bucket_name, s3_key, local_path)
        logger.info(f"[INGESTION] Download complete: {local_path}")
        return local_path
    except (BotoCoreError, ClientError) as e:
        logger.error(f"[INGESTION] S3 download failed for s3://{bucket_name}/{s3_key}: {e}")
        raise


def upload_outputs_to_s3(output_dir: str = "processed_output") -> None:
    bucket_name = os.getenv("S3_BUCKET_NAME")
    if not bucket_name:
        logger.info("[EGRESS] S3_BUCKET_NAME not set; skipping S3 upload.")
        return

    s3_client = get_s3_client()
    files_to_upload = ["cleaned_patients.csv", "metrics_report.json"]

    for filename in files_to_upload:
        local_path = os.path.join(output_dir, filename)
        if not os.path.exists(local_path):
            logger.warning(f"[EGRESS] {local_path} not found, skipping.")
            continue

        s3_key = f"processed_output/{filename}"
        try:
            s3_client.upload_file(local_path, bucket_name, s3_key)
            logger.info(f"[EGRESS] Uploaded {local_path} -> s3://{bucket_name}/{s3_key}")
        except (BotoCoreError, ClientError, S3UploadFailedError) as e:
            logger.error(f"[EGRESS] S3 upload failed for {local_path}: {e}")
            raise


def process_file(
    file_path: str,
    output_dir: str = "processed_output",
    s3_input_key: Optional[str] = None,
) -> dict:
    # Check planned change-control maintenance hold before touching network or files
    if os.getenv("MAINTENANCE_MODE", "false").strip().lower() == "true":
        logger.warning(
            "[CHANGE-CONTROL] MAINTENANCE_MODE=true — pipeline execution placed ON HOLD. Skipping run."
        )
        push_metrics_to_gateway(status=1, maintenance_hold=1)
        return {"status": "ON_HOLD"}

    start_time = datetime.now(timezone.utc)

    try:
        # 0. Resolve input source (S3 ingress if S3_INPUT_KEY is set, otherwise local file)
        if s3_input_key:
            file_path = download_input_from_s3(s3_input_key)

        logger.info(f"[TRANSFORM] Starting processing for file: {file_path}")
        if not os.path.exists(file_path):
            raise FileNotFoundError(f"[TRANSFORM] Input file not found: {file_path}")

        # 1. Read the first sheet (Patient_Data)
        df = pd.read_excel(file_path, sheet_name="Patient_Data")
        total_rows = len(df)
        logger.info(f"[TRANSFORM] Loaded {total_rows} patient records.")

        # 2. Validate schema
        missing_cols = [col for col in REQUIRED_COLUMNS if col not in df.columns]
        if missing_cols:
            raise ValueError(f"[TRANSFORM] Schema validation failed. Missing columns: {missing_cols}")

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

        logger.info(f"[TRANSFORM] Complete in {duration_sec}s. Saved locally to {cleaned_csv_path}")

        # 6. Upload outputs to S3
        upload_outputs_to_s3(output_dir)

        # 7. Push success telemetry to Prometheus Pushgateway
        push_metrics_to_gateway(
            status=1,
            records_processed=total_rows,
            high_risk_patients=high_risk_count,
            total_billing_usd=total_billing,
            duration_seconds=duration_sec,
            maintenance_hold=0,
        )

        return metrics

    except Exception as e:
        duration_sec = round((datetime.now(timezone.utc) - start_time).total_seconds(), 3)
        logger.error(f"Pipeline execution failed: {e}")
        push_metrics_to_gateway(status=0, duration_seconds=duration_sec, maintenance_hold=0)
        sys.exit(1)


if __name__ == "__main__":
    s3_key = os.getenv("S3_INPUT_KEY")
    input_file = os.getenv("INPUT_FILE", "sample_patient_data.xlsx")
    if len(sys.argv) > 1:
        input_file = sys.argv[1]
    process_file(input_file, s3_input_key=s3_key)