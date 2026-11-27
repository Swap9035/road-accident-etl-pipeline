"""Batch ETL pipeline: CSV -> validation/transformation -> PostgreSQL star schema."""
import json
import os
import sys
from datetime import datetime
from pathlib import Path

import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine

load_dotenv()

REQUIRED_COLUMNS = {
    "accident_id", "accident_date", "location", "severity",
    "casualties", "vehicles_involved"
}
NUMERIC_COLUMNS = ["casualties", "vehicles_involved"]


def get_engine() -> Engine:
    user = os.getenv("DB_USER", "etl_user")
    password = os.getenv("DB_PASSWORD", "etl_password")
    host = os.getenv("DB_HOST", "localhost")
    port = os.getenv("DB_PORT", "5433")
    database = os.getenv("DB_NAME", "road_accidents")
    url = f"postgresql+psycopg2://{user}:{password}@{host}:{port}/{database}"
    return create_engine(url, pool_pre_ping=True)


def initialise_schema(engine: Engine) -> None:
    schema_path = Path(__file__).parent / "schema.sql"
    sql_script = schema_path.read_text(encoding="utf-8")
    # Execute statements individually so SQLAlchemy/psycopg2 handles them cleanly.
    statements = [s.strip() for s in sql_script.split(";") if s.strip()]
    with engine.begin() as conn:
        for statement in statements:
            conn.exec_driver_sql(statement)


def clean_chunk(chunk: pd.DataFrame):
    """Return (valid rows, rejected rows); validation rules are intentionally explicit."""
    missing = REQUIRED_COLUMNS - set(chunk.columns)
    if missing:
        raise ValueError(f"CSV is missing required columns: {sorted(missing)}")

    df = chunk.copy()
    df["accident_id"] = df["accident_id"].astype("string").str.strip()
    df["location"] = df["location"].astype("string").str.strip()
    df["severity"] = df["severity"].astype("string").str.strip().str.title()
    df["accident_date"] = pd.to_datetime(df["accident_date"], errors="coerce").dt.date

    for col in NUMERIC_COLUMNS:
        df[col] = pd.to_numeric(df[col], errors="coerce")

    reasons = pd.Series("", index=df.index, dtype="string")
    rules = [
        (df["accident_id"].isna() | (df["accident_id"] == ""), "missing accident_id"),
        (df["accident_date"].isna(), "invalid or missing accident_date"),
        (df["location"].isna() | (df["location"] == ""), "missing location"),
        (df["severity"].isna() | (df["severity"] == ""), "missing severity"),
        (df["casualties"].isna() | (df["casualties"] < 0), "invalid casualties"),
        (df["vehicles_involved"].isna() | (df["vehicles_involved"] <= 0), "invalid vehicles_involved"),
    ]
    for mask, message in rules:
        reasons = reasons.mask((reasons == "") & mask, message)

    rejected_mask = reasons != ""
    rejected = df.loc[rejected_mask].copy()
    if not rejected.empty:
        rejected["reject_reason"] = reasons.loc[rejected_mask]
    valid = df.loc[~rejected_mask].copy()

    # If the same ID occurs more than once in this input, keep the first occurrence.
    duplicate_mask = valid.duplicated(subset=["accident_id"], keep="first")
    if duplicate_mask.any():
        duplicate_rows = valid.loc[duplicate_mask].copy()
        duplicate_rows["reject_reason"] = "duplicate accident_id within input"
        rejected = pd.concat([rejected, duplicate_rows], ignore_index=True)
        valid = valid.loc[~duplicate_mask].copy()

    valid["casualties"] = valid["casualties"].astype(int)
    valid["vehicles_involved"] = valid["vehicles_involved"].astype(int)
    return valid, rejected


def record_rejects(conn, rejected: pd.DataFrame, source_file: str, start_row: int):
    if rejected.empty:
        return
    records = []
    for row in rejected.to_dict(orient="records"):
            reason = str(row.pop("reject_reason"))
            row_number = int(row.pop("_source_row"))

            records.append({
                "source_file": source_file,
                "row_number": row_number,
                "reason": reason,
                "row_data": json.dumps({k: str(v) for k, v in row.items()}, default=str),
            })
    conn.execute(text("""
        INSERT INTO rejected_rows (source_file, row_number, reason, row_data)
        VALUES (:source_file, :row_number, :reason, CAST(:row_data AS JSONB))
    """), records)


def load_valid_rows(conn, valid: pd.DataFrame, source_file: str):
    if valid.empty:
        return 0

    for value in sorted(valid["location"].unique()):
        conn.execute(text("""
            INSERT INTO dim_location(location_name) VALUES (:value)
            ON CONFLICT (location_name) DO NOTHING
        """), {"value": value})

    for value in sorted(valid["severity"].unique()):
        conn.execute(text("""
            INSERT INTO dim_severity(severity_name) VALUES (:value)
            ON CONFLICT (severity_name) DO NOTHING
        """), {"value": value})

    dates = pd.to_datetime(valid["accident_date"])
    date_records = []
    for d in sorted(set(dates)):
        date_records.append({
            "date_key": int(d.strftime("%Y%m%d")),
            "accident_date": d.date(),
            "year": d.year,
            "month": d.month,
            "day": d.day,
            "day_of_week": d.isoweekday(),
        })
    if date_records:
        conn.execute(text("""
            INSERT INTO dim_date(date_key, accident_date, year, month, day, day_of_week)
            VALUES (:date_key, :accident_date, :year, :month, :day, :day_of_week)
            ON CONFLICT (date_key) DO NOTHING
        """), date_records)


    records = valid.to_dict(orient="records")
    for row in records:
        row["date_key"] = int(pd.Timestamp(row["accident_date"]).strftime("%Y%m%d"))
        row["source_file"] = source_file
        row["location_key"] = conn.execute(text(
            "SELECT location_key FROM dim_location WHERE location_name=:v"
        ), {"v": row["location"]}).scalar_one()
        row["severity_key"] = conn.execute(text(
            "SELECT severity_key FROM dim_severity WHERE severity_name=:v"
        ), {"v": row["severity"]}).scalar_one()

    conn.execute(text("""
        INSERT INTO fact_accident
        (accident_id, date_key, location_key, severity_key, casualties, vehicles_involved, source_file)
        VALUES
        (:accident_id, :date_key, :location_key, :severity_key, :casualties, :vehicles_involved, :source_file)
        ON CONFLICT (accident_id) DO UPDATE SET
            date_key=EXCLUDED.date_key,
            location_key=EXCLUDED.location_key,
            severity_key=EXCLUDED.severity_key,
            casualties=EXCLUDED.casualties,
            vehicles_involved=EXCLUDED.vehicles_involved,
            source_file=EXCLUDED.source_file,
            loaded_at=NOW()
    """), records)
    return len(records)


def run_pipeline(csv_path: str, chunk_size: int = 5000) -> dict:
    path = Path(csv_path)
    if not path.exists():
        raise FileNotFoundError(path)

    engine = get_engine()
    initialise_schema(engine)
    run_id = None
    totals = {"rows_read": 0, "rows_loaded": 0, "rows_rejected": 0}

    with engine.begin() as conn:
        run_id = conn.execute(text("""
            INSERT INTO etl_run_log(source_file, status)
            VALUES (:source_file, 'RUNNING') RETURNING run_id
        """), {"source_file": path.name}).scalar_one()

    try:
        # chunksize bounds memory use for larger CSV files.
        for chunk_number, chunk in enumerate(pd.read_csv(path, chunksize=chunk_size), start=0):
            start_row = chunk_number * chunk_size + 2

            chunk = chunk.copy()
            chunk["_source_row"] = range(start_row, start_row + len(chunk))
            valid, rejected = clean_chunk(chunk)
            with engine.begin() as conn:
                record_rejects(conn, rejected, path.name, start_row)
                loaded = load_valid_rows(conn, valid, path.name)
            totals["rows_read"] += len(chunk)
            totals["rows_loaded"] += loaded
            totals["rows_rejected"] += len(rejected)

        with engine.begin() as conn:
            conn.execute(text("""
                UPDATE etl_run_log
                SET status='SUCCESS', finished_at=NOW(),
                    rows_read=:rows_read,
                    rows_loaded=:rows_loaded,
                    rows_rejected=:rows_rejected
                WHERE run_id=:run_id
            """), {**totals, "run_id": run_id})
    except Exception as exc:
        with engine.begin() as conn:
            conn.execute(text("""
                UPDATE etl_run_log
                SET status='FAILED', finished_at=NOW(), error_message=:error,
                    rows_read=:rows_read, rows_loaded=:rows_loaded, rows_rejected=:rows_rejected
                WHERE run_id=:run_id
            """), {
                "error": str(exc)[:4000], **totals, "run_id": run_id
            })
        raise
    finally:
        engine.dispose()

    return {"run_id": run_id, **totals, "status": "SUCCESS"}


if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Usage: python pipeline.py data/road_accidents.csv")
        raise SystemExit(2)
    size = int(os.getenv("CHUNK_SIZE", "5000"))
    print(run_pipeline(sys.argv[1], chunk_size=size))
