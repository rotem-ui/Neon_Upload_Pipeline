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
@app.get("/")
def run_pipeline():
    try:
        sftp_host, sftp_user, sftp_pass, neon_db_url = load_environment_variables()
        
        return {"status": "success", "message": "Pipeline executed"}

    except Exception as e:
        return JSONResponse(
            status_code=500,
            content={"status": "error", "detail": str(e)}
        )

def load_environment_variables():
    """Load environment variables from .env file."""

    
    load_dotenv()
    
    sftp_host = os.getenv('SFTP_HOST')
    sftp_user = os.getenv('SFTP_USER')
    sftp_pass = os.getenv('SFTP_PASS')
    neon_db_url = os.getenv('NEON_DATABASE_URL')
    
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
        remote_file_path: Path to file on remote FTP server
        local_file_path: Path where file will be saved locally
    """
    ftp = None
    
    try:
        print(f"Connecting to FTP server: {ftp_host}")
        ftp = FTP(ftp_host)
        ftp.login(ftp_user, ftp_pass)
        
        print(f"Downloading file: {remote_file_path}")
        with open(local_file_path, 'wb') as f:
            ftp.retrbinary(f'RETR {remote_file_path}', f.write)
        print(f"File downloaded successfully to: {local_file_path}")
        
    except all_errors as e:
        raise Exception(f"FTP connection/download error: {e}")
    except FileNotFoundError as e:
        raise Exception(f"Remote file not found: {e}")
    finally:
        if ftp:
            ftp.quit()


def read_csv(file_path):
    """
    Read CSV file using Pandas.
    
    Args:
        file_path: Path to CSV file
        
    Returns:
        DataFrame containing CSV data
    """
    try:
        print(f"Reading CSV file: {file_path}")
        df = pd.read_csv(file_path)
        
        # Strip whitespace from column names
        df.columns = df.columns.str.strip()
        
        # Rename problematic columns
        df = df.rename(columns={
            'index': 'crm_index',
        })
        
        # Convert Israeli date format (dd/mm/yyyy) to PostgreSQL DATE format
        date_columns = ['DOB']  # Add other date columns here if needed
        for col in date_columns:
            if col in df.columns:
                try:
                    # Convert to datetime object (not string) - PostgreSQL will handle it
                    df[col] = pd.to_datetime(df[col], format='%d/%m/%Y', errors='coerce')
                    print(f"Converted {col} to datetime format")
                except Exception as e:
                    print(f"Warning: Could not convert {col}: {e}")
        
        # Clean mobile numbers: convert float to string, remove .0, ensure 10 digits starting with 0
        mobile_columns = ['Mobile']  # Add other mobile columns here if needed
        for col in mobile_columns:
            if col in df.columns:
                try:
                    def format_mobile(value):
                        # Handle NaN values
                        if pd.isna(value):
                            return ''
                        # Convert to string and remove .0 from float conversion
                        str_value = str(value).replace('.0', '')
                        # Extract only digits
                        digits_only = ''.join(c for c in str_value if c.isdigit())
                        # Pad to 10 digits and take last 10 if longer
                        return digits_only.zfill(10)[-10:] if digits_only else ''
                    
                    df[col] = df[col].apply(format_mobile)
                    print(f"Cleaned {col} column to 10-digit format")
                except Exception as e:
                    print(f"Warning: Could not format mobile number in {col}: {e}")
        
        print(f"CSV loaded successfully. Shape: {df.shape}")
        return df
    except FileNotFoundError as e:
        raise Exception(f"CSV file not found: {e}")
    except pd.errors.ParserError as e:
        raise Exception(f"Error parsing CSV: {e}")


def upload_to_postgres(df, neon_db_url, table_name='staging_contacts'):
    """
    Upload DataFrame to PostgreSQL database on Neon.
    Appends data if table exists, creates table if it doesn't.
    
    Args:
        df: Pandas DataFrame to upload
        neon_db_url: Neon database connection URL (must include sslmode=require)
        table_name: Target table name in database
    """
    engine = None
    
    try:
        print(f"Connecting to Neon database...")
        # Remove datestyle from URL if present (it's not a valid SQLAlchemy parameter)
        clean_url = neon_db_url.replace('&datestyle=ISO', '')
        engine = create_engine(clean_url, echo=False)
        
        # Test connection and set datestyle
        with engine.connect() as conn:
            # Set datestyle to ISO for proper date handling
            conn.execute(text("SET datestyle TO ISO"))
            conn.commit()
            print("Database connection successful")
        
        # Check if table exists
        inspector = inspect(engine)
        table_exists = inspector.has_table(table_name)
        
        if table_exists:
            print(f"Table '{table_name}' exists. Appending data...")
            df.to_sql(table_name, engine, if_exists='append', index=False)
        else:
            print(f"Table '{table_name}' does not exist. Creating new table...")
            df.to_sql(table_name, engine, if_exists='replace', index=False)
        
        print(f"Data uploaded successfully to '{table_name}'")
        
    except Exception as e:
        raise Exception(f"Database upload failed: {e}")
    finally:
        if engine:
            engine.dispose()


def process_csv_file(file_path, neon_db_url, processed_folder):
    """
    Process a single CSV file: read and upload to database.
    
    Args:
        file_path: Path to CSV file to process
        neon_db_url: Neon database connection URL
        processed_folder: Path to folder where processed files are moved
        
    Returns:
        True if successful, False otherwise
    """
    try:
        print(f"\n{'='*60}")
        print(f"Processing file: {file_path}")
        print(f"{'='*60}")
        
        # Read CSV into DataFrame
        df = read_csv(file_path)
        
        # Upload to Neon PostgreSQL
        upload_to_postgres(df, neon_db_url)
        
        print(f"✓ File processed successfully!\n")
        return True
        
    except Exception as e:
        print(f"✗ Error processing file {file_path}: {e}\n", file=sys.stderr)
        return False


def list_sftp_files(ftp_host, ftp_user, ftp_pass, remote_folder):
    """
    List all CSV files in a remote FTP folder.
    
    Args:
        ftp_host: FTP server hostname
        ftp_user: FTP username
        ftp_pass: FTP password
        remote_folder: Path to remote folder
        
    Returns:
        List of filenames in the folder
    """
    ftp = None
    files = []
    
    try:
        ftp = FTP(ftp_host)
        ftp.login(ftp_user, ftp_pass)
        ftp.cwd(remote_folder)
        
        # List files in remote folder
        try:
            items = ftp.nlst()
            for item in items:
                # Only get files (not directories) that are CSV
                if not item.startswith('.') and item.endswith('.csv'):
                    files.append(item)
        except all_errors:
            print(f"Remote folder not found: {remote_folder}")
            
    except all_errors as e:
        raise Exception(f"FTP connection error: {e}")
    finally:
        if ftp:
            ftp.quit()
    
    return files


def download_sftp_file(ftp_host, ftp_user, ftp_pass, remote_file_path, local_file_path):
    """
    Download a file from FTP server.
    
    Args:
        ftp_host: FTP server hostname
        ftp_user: FTP username
        ftp_pass: FTP password
        remote_file_path: Full path to file on remote FTP server
        local_file_path: Local path where file will be saved
    """
    ftp = None
    
    try:
        ftp = FTP(ftp_host)
        ftp.login(ftp_user, ftp_pass)
        
        with open(local_file_path, 'wb') as f:
            ftp.retrbinary(f'RETR {remote_file_path}', f.write)
        print(f"Downloaded: {remote_file_path} → {local_file_path}")
        
    except all_errors as e:
        raise Exception(f"FTP connection/download error: {e}")
    except FileNotFoundError as e:
        raise Exception(f"Remote file not found: {e}")
    finally:
        if ftp:
            ftp.quit()


def move_sftp_file(ftp_host, ftp_user, ftp_pass, remote_file_path, done_folder):
    """
    Move a processed file to the done folder on FTP.
    
    Args:
        ftp_host: FTP server hostname
        ftp_user: FTP username
        ftp_pass: FTP password
        remote_file_path: Current full path of file on FTP
        done_folder: Remote folder path where processed files go
    """
    ftp = None
    
    try:
        ftp = FTP(ftp_host)
        ftp.login(ftp_user, ftp_pass)
        
        # Get filename
        filename = os.path.basename(remote_file_path)
        new_remote_path = f"{done_folder.rstrip('/')}/{filename}"
        
        # Rename/move file on FTP
        ftp.rename(remote_file_path, new_remote_path)
        print(f"Moved on FTP: {remote_file_path} → {new_remote_path}")
        
    except all_errors as e:
        print(f"Warning: Could not move file on FTP: {e}", file=sys.stderr)
    finally:
        if ftp:
            ftp.quit()


@app.get("/api/process")
async def process_handler():
    """Serverless endpoint - processes one CSV file per call"""
    try:
        load_dotenv()
        sftp_host = os.getenv('SFTP_HOST')
        sftp_user = os.getenv('SFTP_USER')
        sftp_pass = os.getenv('SFTP_PASS')
        neon_db_url = os.getenv('NEON_DATABASE_URL')
        
        if not all([sftp_host, sftp_user, sftp_pass, neon_db_url]):
            return JSONResponse({"error": "Missing env variables"}, status_code=400)
        
        REMOTE_FOLDER = "/yeshftptransfer/export"
        DONE_FOLDER = "/yeshftptransfer/done"
        
        # List files in remote folder
        files = list_sftp_files(sftp_host, sftp_user, sftp_pass, REMOTE_FOLDER)
        
        if not files:
            return JSONResponse({"message": "No files to process"}, status_code=200)
        
        # Process first file
        filename = files[0]
        remote_file_path = f"{REMOTE_FOLDER}/{filename}"
        local_file_path = f"/tmp/{filename}"
        
        try:
            download_sftp_file(sftp_host, sftp_user, sftp_pass, remote_file_path, local_file_path)
            success = process_csv_file(local_file_path, neon_db_url, "")
            
            if success:
                move_sftp_file(sftp_host, sftp_user, sftp_pass, remote_file_path, DONE_FOLDER)
                if os.path.exists(local_file_path):
                    os.remove(local_file_path)
                return JSONResponse({"message": f"Processed: {filename}"}, status_code=200)
            else:
                return JSONResponse({"error": f"Failed to process {filename}"}, status_code=500)
        
        except Exception as e:
            return JSONResponse({"error": str(e)}, status_code=500)
    
    except Exception as e:
        return JSONResponse({"error": str(e)}, status_code=500)
