import os
import json
from http.server import BaseHTTPRequestHandler
from ftplib import FTP, all_errors
import pandas as pd
from sqlalchemy import create_engine
from dotenv import load_dotenv

REMOTE_FOLDER = "/yeshftptransfer/export"
DONE_FOLDER = "/yeshftptransfer/done"
TABLE_NAME = "staging_contacts"


def _env_required(name: str) -> str:
    v = os.getenv(name)
    if not v:
        raise ValueError(f"Missing required env var: {name}")
    return v


def list_csv_files(host: str, user: str, password: str, remote_folder: str) -> list[str]:
    ftp = FTP(host, timeout=30)
    try:
        ftp.login(user, password)
        ftp.cwd(remote_folder)
        files = ftp.nlst()
        return [f for f in files if f.lower().endswith(".csv")]
    finally:
        try:
            ftp.quit()
        except Exception:
            pass


def download_file(host: str, user: str, password: str, remote_path: str, local_path: str) -> None:
    ftp = FTP(host, timeout=60)
    try:
        ftp.login(user, password)
        local_dir = os.path.dirname(local_path)
        if local_dir:
            os.makedirs(local_dir, exist_ok=True)

        with open(local_path, "wb") as f:
            ftp.retrbinary(f"RETR {remote_path}", f.write)
    finally:
        try:
            ftp.quit()
        except Exception:
            pass


def move_file(host: str, user: str, password: str, remote_path: str, done_folder: str) -> None:
    ftp = FTP(host, timeout=30)
    try:
        ftp.login(user, password)
        filename = os.path.basename(remote_path)
        new_path = f"{done_folder.rstrip('/')}/{filename}"
        ftp.rename(remote_path, new_path)
    finally:
        try:
            ftp.quit()
        except Exception:
            pass


def append_df_to_neon(df: pd.DataFrame, db_url: str, table_name: str) -> int:
    """
    Appends dataframe rows to Postgres table (Neon). Returns inserted row count.
    Assumes the table already exists and schema matches dataframe columns.
    """
    engine = create_engine(db_url)
    try:
        # Append only
        df.to_sql(table_name, engine, if_exists="append", index=False, method="multi")
        return int(len(df))
    finally:
        engine.dispose()


class handler(BaseHTTPRequestHandler):
    def _send_json(self, status_code: int, payload: dict) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status_code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        """
        Health check:
          /api/process1625.py?health=1

        Run pipeline:
          /api/process1625.py
        """
        try:
            # Safe locally; in Vercel env vars come from dashboard
            load_dotenv()

            # Required env vars (as you configured in Vercel)
            host = _env_required("SFTP_HOST")
            user = _env_required("SFTP_USER")
            password = _env_required("SFTP_PASS")
            db_url = _env_required("NEON_DATABASE_URL")

            # Health
            if "health=1" in (self.path or ""):
                return self._send_json(200, {"ok": True})

            files = list_csv_files(host, user, password, REMOTE_FOLDER)
            if not files:
                return self._send_json(200, {"message": "No CSV files to process"})

            filename = files[0]
            remote_path = f"{REMOTE_FOLDER.rstrip('/')}/{filename}"
            local_path = f"/tmp/{filename}"

            download_file(host, user, password, remote_path, local_path)

            # Read CSV
            df = pd.read_csv(local_path)

            if df is None or df.empty:
                return self._send_json(500, {"error": "CSV empty or unreadable", "file": filename})

            inserted = append_df_to_neon(df, db_url, TABLE_NAME)

            # Move to done only after successful upload
            move_file(host, user, password, remote_path, DONE_FOLDER)

            # Cleanup
            try:
                os.remove(local_path)
            except Exception:
                pass

            return self._send_json(
                200,
                {
                    "message": "Processed",
                    "file": filename,
                    "rows_inserted": inserted,
                    "table": TABLE_NAME,
                },
            )

        except all_errors as e:
            return self._send_json(500, {"error": "FTP error", "detail": str(e)})

        except Exception as e:
            return self._send_json(500, {"error": "Unhandled error", "detail": str(e)})

    def do_POST(self):
        # Optional: allow POST to run pipeline too
        return self.do_GET()
