import csv
import io
import json
import os
import subprocess
import sys
import threading
import zipfile

from datetime import datetime
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import unquote, urlparse


# ==========================================
# RETAILIQ BACKEND CONFIGURATION
# ==========================================

BASE_DIR = Path(__file__).resolve().parent
WEB_DIR = BASE_DIR / "website"
DATASET_FILE = BASE_DIR / "retail_sales.csv"
RESULTS_FILE = BASE_DIR / "results.txt"
REPORTS_DIR = BASE_DIR / "reports"

HADOOP_SCRIPT = BASE_DIR / "run_hadoop_streaming.ps1"

HOST = "127.0.0.1"
PORT = 8050

REQUIRED_COLUMNS = [
    "transaction_id",
    "store_id",
    "product_id",
    "product_name",
    "category",
    "quantity",
    "unit_price",
    "timestamp"
]


# ==========================================
# JOB STATUS
# ==========================================

job_state = {
    "status": "idle",
    "message": "Waiting for a MapReduce job.",
    "started_at": None,
    "finished_at": None,
    "output": ""
}

job_lock = threading.Lock()


# ==========================================
# JSON RESPONSE HELPER
# ==========================================

def send_json(handler, data, status=200):
    body = json.dumps(data, ensure_ascii=False).encode("utf-8")

    handler.send_response(status)
    handler.send_header("Content-Type", "application/json; charset=utf-8")
    handler.send_header("Content-Length", str(len(body)))
    handler.send_header("Access-Control-Allow-Origin", "*")
    handler.end_headers()

    handler.wfile.write(body)


# ==========================================
# CSV VALIDATION
# ==========================================

def validate_csv(content):

    try:
        text = content.decode("utf-8-sig")
        reader = csv.DictReader(io.StringIO(text))

        if reader.fieldnames != REQUIRED_COLUMNS:
            return False, "CSV columns do not match the required format."

        row_count = 0

        for row in reader:

            if None in row or any(
                row.get(column) is None or not row[column].strip()
                for column in REQUIRED_COLUMNS
            ):
                return False, "CSV contains missing or incomplete values."

            try:
                quantity = int(row["quantity"])
                unit_price = float(row["unit_price"])

                if quantity <= 0 or unit_price < 0:
                    return False, "Quantity must be positive and price cannot be negative."

                datetime.fromisoformat(row["timestamp"])

            except ValueError:
                return False, f"Invalid numeric value or timestamp at data row {row_count + 2}."

            row_count += 1

        if row_count == 0:
            return False, "The uploaded CSV contains no transactions."

        return True, f"CSV validated successfully. {row_count} transactions found."

    except Exception as error:
        return False, str(error)


# ==========================================
# PARSE HADOOP RESULTS
# ==========================================
def parse_results():

    if not RESULTS_FILE.exists():
        return {
            "ok": False,
            "message": "Hadoop results file not found."
        }

    data = {
        "categories": [],
        "daily": [],
        "hourly": [],
        "stores": [],
        "products": [],
        "productRevenue": [],
        "summary": {
            "totalRevenue": 0,
            "totalTransactions": 0
        }
    }

    try:
        with open(RESULTS_FILE, "r", encoding="utf-8") as file:

            for line in file:
                line = line.strip()

                if not line or "|" not in line:
                    continue

                record_type, value = line.split("|", 1)

                key_value = value.rsplit(None, 1)

                if len(key_value) != 2:
                    continue

                name = key_value[0].strip()

                try:
                    amount = float(key_value[1])
                except ValueError:
                    continue

                item = {
                    "name": name,
                    "value": amount
                }

                record_type = record_type.strip()

                if record_type == "CATEGORY":
                    data["categories"].append(item)

                elif record_type == "DAY":
                    data["daily"].append(item)

                elif record_type == "HOUR":
                    data["hourly"].append(item)

                elif record_type == "STORE":
                    data["stores"].append(item)

                elif record_type == "PRODUCT":
                    data["products"].append(item)

                elif record_type == "PRODUCT_REVENUE":
                    data["productRevenue"].append(item)

                elif record_type == "TOTAL":

                    if name == "Revenue":
                        data["summary"]["totalRevenue"] = amount

                    elif name == "Transactions":
                        data["summary"]["totalTransactions"] = int(amount)

        return {
            "ok": True,
            **data
        }

    except Exception as error:
        return {
            "ok": False,
            "message": str(error)
        }
# ==========================================
# HDFS STATUS
# ==========================================

def get_hdfs_status():

    hdfs = Path(r"C:\hadoop\bin\hdfs.cmd")

    if not hdfs.exists():
        return {
            "connected": False,
            "message": "Hadoop executable not found."
        }

    try:

        result = subprocess.run(
            [str(hdfs), "dfsadmin", "-report"],
            capture_output=True,
            text=True,
            timeout=15,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0)
        )

        if result.returncode != 0:
            return {
                "connected": False,
                "message": result.stderr.strip() or "HDFS is unavailable."
            }

        output = result.stdout

        import re

        live_nodes = 0

        match = re.search(r"Live datanodes\s*\((\d+)\)", output)

        if match:
            live_nodes = int(match.group(1))

        safe_mode = subprocess.run(
            [str(hdfs), "dfsadmin", "-safemode", "get"],
            capture_output=True,
            text=True,
            timeout=10,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0)
        )

        return {
            "connected": True,
            "liveDataNodes": live_nodes,
            "safeMode": safe_mode.stdout.strip(),
            "message": "HDFS is connected."
        }

    except Exception as error:

        return {
            "connected": False,
            "message": str(error)
        }


# ==========================================
# MAPREDUCE BACKGROUND WORKER
# ==========================================

def run_mapreduce_worker():

    global job_state

    try:

        with job_lock:
            job_state["status"] = "running"
            job_state["message"] = "Hadoop MapReduce is processing the dataset."
            job_state["started_at"] = datetime.now().isoformat()
            job_state["finished_at"] = None
            job_state["output"] = ""

        result = subprocess.run(
            [
                "powershell",
                "-ExecutionPolicy",
                "Bypass",
                "-File",
                str(HADOOP_SCRIPT)
            ],
            cwd=str(BASE_DIR),
            capture_output=True,
            text=True,
            timeout=1800
        )

        output = result.stdout + "\n" + result.stderr

        if result.returncode != 0:
            raise RuntimeError(output[-4000:])

        if not RESULTS_FILE.exists():
            raise RuntimeError("MapReduce completed but results.txt was not created.")

        # Regenerate dashboard charts and CSV reports.
        dashboard_script = BASE_DIR / "dashboard.py"

        dashboard_result = subprocess.run(
            [sys.executable, str(dashboard_script)],
            cwd=str(BASE_DIR),
            capture_output=True,
            text=True,
            timeout=300
        )

        if dashboard_result.returncode != 0:
            raise RuntimeError(
                "MapReduce succeeded, but dashboard report generation failed:\n"
                + dashboard_result.stderr[-3000:]
            )

        with job_lock:
            job_state["status"] = "completed"
            job_state["message"] = "MapReduce and dashboard report generation completed."
            job_state["finished_at"] = datetime.now().isoformat()
            job_state["output"] = output[-4000:]

    except Exception as error:

        with job_lock:
            job_state["status"] = "failed"
            job_state["message"] = str(error)
            job_state["finished_at"] = datetime.now().isoformat()


def start_mapreduce():

    with job_lock:

        if job_state["status"] == "running":
            return False

    thread = threading.Thread(
        target=run_mapreduce_worker,
        daemon=True
    )

    thread.start()

    return True


# ==========================================
# HTTP SERVER
# ==========================================

class RetailIQHandler(SimpleHTTPRequestHandler):

    def __init__(self, *args, **kwargs):
        super().__init__(*args, directory=str(WEB_DIR), **kwargs)

    def log_message(self, format, *args):
        print("[RetailIQ]", format % args)

    # --------------------------------------
    # GET REQUESTS
    # --------------------------------------

    def do_GET(self):

        path = urlparse(self.path).path

        if path == "/api/data":
            send_json(self, parse_results())
            return

        if path == "/api/hdfs":
            send_json(self, get_hdfs_status())
            return

        if path == "/api/job-status":

            with job_lock:
                status = dict(job_state)

            send_json(self, status)
            return

        if path.startswith("/api/download/"):
            self.download_file(path)
            return

        if path == "/":
            self.path = "/index.html"

        super().do_GET()

    # --------------------------------------
    # POST REQUESTS
    # --------------------------------------

    def do_POST(self):

        path = urlparse(self.path).path

        try:

            content_length = int(self.headers.get("Content-Length", 0))

            if content_length > 50 * 1024 * 1024:
                send_json(
                    self,
                    {"ok": False, "message": "Upload exceeds the 50 MB limit."},
                    413
                )
                return

            body = self.rfile.read(content_length)

            if path == "/api/upload-csv":

                payload = json.loads(body.decode("utf-8"))

                filename = payload.get("filename", "uploaded.csv")
                content = payload.get("content", "")

                if not filename.lower().endswith(".csv"):
                    send_json(
                        self,
                        {"ok": False, "message": "Please upload a CSV file."},
                        400
                    )
                    return

                if not isinstance(content, str):
                    send_json(
                        self,
                        {"ok": False, "message": "Invalid CSV content."},
                        400
                    )
                    return

                valid, message = validate_csv(content.encode("utf-8"))

                if not valid:
                    send_json(
                        self,
                        {"ok": False, "message": message},
                        400
                    )
                    return

                DATASET_FILE.write_text(
                    content,
                    encoding="utf-8-sig"
                )

                send_json(
                    self,
                    {
                        "ok": True,
                        "message": message,
                        "filename": filename,
                        "saved": str(DATASET_FILE)
                    }
                )
                return

            if path == "/api/run-job":

                started = start_mapreduce()

                if not started:
                    send_json(
                        self,
                        {
                            "ok": False,
                            "message": "A MapReduce job is already running."
                        },
                        409
                    )
                    return

                send_json(
                    self,
                    {
                        "ok": True,
                        "message": "MapReduce job started."
                    },
                    202
                )
                return

            send_json(
                self,
                {"ok": False, "message": "API endpoint not found."},
                404
            )

        except Exception as error:

            send_json(
                self,
                {"ok": False, "message": str(error)},
                500
            )

    # --------------------------------------
    # DOWNLOAD FILES
    # --------------------------------------

    def download_file(self, path):

        filename = unquote(path.split("/api/download/", 1)[1])

        allowed_files = {
            "results.txt": RESULTS_FILE,
            "retail_sales.csv": DATASET_FILE
        }

        if filename in allowed_files:
            file_path = allowed_files[filename]

        elif filename == "reports.zip":

            memory_file = io.BytesIO()

            with zipfile.ZipFile(
                memory_file,
                "w",
                zipfile.ZIP_DEFLATED
            ) as archive:

                if REPORTS_DIR.exists():

                    for file in REPORTS_DIR.iterdir():

                        if file.is_file():
                            archive.write(file, arcname=file.name)

            content = memory_file.getvalue()

            self.send_response(200)
            self.send_header("Content-Type", "application/zip")
            self.send_header(
                "Content-Disposition",
                'attachment; filename="RetailIQ_Reports.zip"'
            )
            self.send_header("Content-Length", str(len(content)))
            self.end_headers()
            self.wfile.write(content)
            return

        else:

            file_path = REPORTS_DIR / filename

            if file_path.parent.resolve() != REPORTS_DIR.resolve():
                self.send_error(403)
                return

        if not file_path.exists() or not file_path.is_file():
            self.send_error(404, "Requested file not found.")
            return

        content = file_path.read_bytes()

        self.send_response(200)
        self.send_header(
            "Content-Type",
            "application/octet-stream"
        )
        self.send_header(
            "Content-Disposition",
            f'attachment; filename="{file_path.name}"'
        )
        self.send_header("Content-Length", str(len(content)))
        self.end_headers()

        self.wfile.write(content)


# ==========================================
# START SERVER
# ==========================================

if __name__ == "__main__":

    if not WEB_DIR.exists():
        raise FileNotFoundError(f"Website folder not found: {WEB_DIR}")

    if not HADOOP_SCRIPT.exists():
        raise FileNotFoundError(f"Hadoop script not found: {HADOOP_SCRIPT}")

    print("=" * 55)
    print("             RETAILIQ BACKEND SERVER")
    print("=" * 55)
    print(f"Website: http://localhost:{PORT}")
    print(f"API:     http://localhost:{PORT}/api/data")
    print(f"HDFS:    http://localhost:{PORT}/api/hdfs")
    print("=" * 55)

    server = ThreadingHTTPServer((HOST, PORT), RetailIQHandler)

    try:
        server.serve_forever()

    except KeyboardInterrupt:
        print("\nShutting down RetailIQ server...")

    finally:
        server.server_close()