"""
Data Pipeline Automation - Vercel Serverless Function
Processes one CSV file per request from FTP and uploads to Neon PostgreSQL.
"""

from fastapi import FastAPI
from fastapi.responses import JSONResponse
import os
import sys
from pathlib import Path
from datetime import datetime
from ftplib import FTP, all_errors
import pandas as pd
from sqlalchemy import create_engine, inspect, text
from dotenv import load_dotenv

app = FastAPI()


@app.get("/health")
def health():
    return {"ok": True}


def load_environment_variables():
    """Load environment variables from .env file."""
    load_dotenv()

    sftp_host = os.getenv("SFTP_HOST")
    sftp_user = os.getenv("SFTP_USER")
    sftp_pass = os.getenv("SFTP_PASS")
    neon_db_url = os.getenv("NEON_DATABASE_URL")

    if not all([sftp_host, sftp_user, sftp_pass, neon_db_url]):
        raise ValueError("Missing required environment variables. Check your .env file.")

    return sftp_host, sftp_user, sftp_pass, neon_db_url


def download_from_sftp(ftp_host, ftp_user, ftp_pass, remote_file_path, local_file_path):
    """
    Download a CSV file from FTP server.

    Args:
        ftp_host: FTP server hostname
        ftp_user: FTP username
        ftp_pass: FTP password
        remote_file_path: Path to file on FTP server
        local_file_path: Local path to save downloaded file

    Returns:
        bool: True if download successful, False otherwise
    """
    try:
        ftp = FTP(ftp_host, timeout=30)
        ftp.login(ftp_user, ftp_pass)

        # Ensure local directory exists
        os.makedirs(os.path.dirname(local_file_path), exist_ok=True)

        with open(local_file_path, "wb") as local_file:
            ftp.retrbinary(f"RETR {remote_file_path}", local_file.write)

        ftp.quit()
        return True
    except all_errors as e:
        print(f"FTP download error: {e}")
        return False


def list_sftp_files(ftp_host, ftp_user, ftp_pass, remote_folder):
    """List files in remote folder on FTP server."""
    try:
        ftp = FTP(ftp_host, timeout=30)
        ftp.login(ftp_user, ftp_pass)
        ftp.cwd(remote_folder)
        files = ftp.nlst()
        ftp.quit()
        return files
    except all_errors as e:
        print(f"FTP list error: {e}")
        return []


def move_sftp_file(ftp_host, ftp_user, ftp_pass, remote_file_path, done_folder):
    """Move a processed file to done folder on FTP server."""
    try:
        ftp = FTP(ftp_host, timeout=30)
        ftp.login(ftp_user, ftp_pass)

        filename = os.path.basename(remote_file_path)
        done_path = f"{done_folder}/{filename}"

        ftp.rename(remote_file_path, done_path)
        ftp.quit()
        return True
    except all_errors as e:
        print(f"FTP move error: {e}")
        return False


def read_csv_file(file_path):
    """Read CSV file and return DataFrame."""
    try:
        df = pd.read_csv(file_path)
        return df
    except Exception as e:
        print(f"CSV read error: {e}")
        return None


def upload_to_postgres(df, db_url, table_name):
    """Upload DataFrame to PostgreSQL table."""
    try:
        engine = create_engine(db_url)

        # Create table if it doesn't exist
        inspector = inspect(engine)
        if table_name not in inspector.get_table_names():
            df.head(0).to_sql(table_name, engine, if_exists="replace", index=False)

        # Append data
        df.to_sql(table_name, engine, if_exists="append", index=False)

        engine.dispose()
        return True
    except Exception as e:
        print(f"Postgres upload error: {e}")
        return False


def process_csv_file(file_path, db_url, table_name):
    """Process CSV file and upload to database."""
    df = read_csv_file(file_path)
    if df is None or df.empty:
        return False
    return upload_to_postgres(df, db_url, table_name)


@app.get("/")
async def process_handler():
    """Serverless endpoint - processes one CSV file per call"""
    try:
        load_dotenv()

        sftp_host = os.getenv("SFTP_HOST")
        sftp_user = os.getenv("SFTP_USER")
        sftp_pass = os.getenv("SFTP_PASS")
        neon_db_url = os.getenv("NEON_DATABASE_URL")

        if not all([sftp_host, sftp_user, sftp_pass, neon_db_url]):
            return JSONResponse(
                status_code=400,
                content={"error": "Missing required environment variables."},
            )

        # Folders on FTP
        remote_folder = "/yeshftptransfer/export"
        done_folder = "/yeshftptransfer/done"

        files = list_sftp_files(sftp_host, sftp_user, sftp_pass, remote_folder)
        if not files:
            return JSONResponse(status_code=200, content={"message": "No files to process"})

        # Take the first file (one per run)
        filename = files[0]
        remote_file_path = f"{remote_folder}/{filename}"
        local_file_path = f"/tmp/{filename}"

        # Download
        if not download_from_sftp(sftp_host, sftp_user, sftp_pass, remote_file_path, local_file_path):
            return JSONResponse(status_code=500, content={"error": "Failed to download file"})

        # Upload
        table_name = ""  # keep your current behavior (empty means your code decides elsewhere / or set it explicitly)
        success = process_csv_file(local_file_path, neon_db_url, table_name)

        if not success:
            return JSONResponse(status_code=500, content={"error": "Failed to process CSV file"})

        # Move to done
        moved = move_sftp_file(sftp_host, sftp_user, sftp_pass, remote_file_path, done_folder)
        if not moved:
            return JSONResponse(status_code=500, content={"error": "Processed but failed to move file to done"})

        # Cleanup local
        try:
            if os.path.exists(local_file_path):
                os.remove(local_file_path)
        except Exception:
            pass

        return JSONResponse(status_code=200, content={"message": f"Processed: {filename}"})

    except Exception as e:
        return JSONResponse(status_code=500, content={"error": str(e)})

# Add this at the end of your file
handler = app
