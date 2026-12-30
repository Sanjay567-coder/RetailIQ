import csv
import io
import math
from collections import defaultdict
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from fastapi import FastAPI, File, HTTPException, Request, UploadFile
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse, PlainTextResponse, StreamingResponse


# ==========================================
# RETAILIQ - VERCEL PYTHON MAPREDUCE BACKEND
# ==========================================
# NOTE:
# This module provides a stateless, Vercel-compatible FastAPI backend
# that executes Python-based MapReduce processing (Map -> Shuffle/Sort -> Reduce).
# It does NOT execute Hadoop or PowerShell. The existing local Hadoop
# implementation (server.py, mapper.py, reducer.py, run_hadoop_streaming.ps1,
# dashboard.py) remains untouched for local Hadoop execution.

APP_DIR = Path(__file__).resolve().parent
WEB_DIR = APP_DIR.parent
DEFAULT_DATASET_FILE = WEB_DIR / "data" / "retail_sales.csv"

REQUIRED_COLUMNS = [
    "transaction_id",
    "store_id",
    "product_id",
    "product_name",
    "category",
    "quantity",
    "unit_price",
    "timestamp",
]

ENGINE_NAME = "python-mapreduce"
ENGINE_LABEL = "Python MapReduce Engine (Vercel Serverless)"
MAX_UPLOAD_BYTES = 4 * 1024 * 1024  # 4 MB safe limit under Vercel's 4.5 MB payload cap

app = FastAPI(
    title="RetailIQ Analytics API",
    description="Vercel-compatible Python MapReduce analytics backend for RetailIQ.",
    version="1.0.0",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Warm-instance cache ONLY for the bundled, read-only default dataset.
# Uploaded datasets are never cached globally to avoid stale/cross-user results.
_default_cache: Dict[str, Any] = {
    "mtime": None,
    "analytics": None,
    "results_txt": None,
}


# ==========================================
# VALIDATION & PARSING HELPERS
# ==========================================

def parse_timestamp(raw: str) -> datetime:
    """Parse ISO-8601 timestamps (supports both 'T' and space separators, optional 'Z')."""
    value = raw.strip()
    if value.endswith("Z"):
        value = value[:-1] + "+00:00"
    return datetime.fromisoformat(value)


def normalize_headers(fieldnames: Optional[List[str]]) -> List[str]:
    if not fieldnames:
        return []
    return [col.strip().lstrip("\ufeff") for col in fieldnames]


def validate_and_parse_csv(content: bytes) -> Tuple[List[Dict[str, Any]], int, List[str], Optional[str]]:
    """
    Validate CSV bytes and extract valid retail transaction records.

    Returns:
        (valid_records, invalid_row_count, warning_samples, fatal_error)
    """
    if not content or not content.strip():
        return [], 0, [], "The uploaded CSV file is empty."

    try:
        text = content.decode("utf-8-sig")
    except UnicodeDecodeError:
        try:
            text = content.decode("latin-1")
        except Exception as exc:
            return [], 0, [], f"Unable to decode CSV file: {exc}"

    reader = csv.DictReader(io.StringIO(text))
    if not reader.fieldnames:
        return [], 0, [], "CSV file does not contain a header row."

    cleaned_headers = normalize_headers(reader.fieldnames)
    missing_columns = [col for col in REQUIRED_COLUMNS if col not in cleaned_headers]
    if missing_columns:
        return (
            [],
            0,
            [],
            f"Missing required columns: {', '.join(missing_columns)}",
        )

    # Map cleaned header names to the original reader keys
    header_map = dict(zip(cleaned_headers, reader.fieldnames))

    valid_records: List[Dict[str, Any]] = []
    invalid_count = 0
    warnings: List[str] = []
    data_row_index = 1  # 1-based header is row 1; first data row is row 2

    for raw_row in reader:
        data_row_index += 1

        # Skip completely blank lines
        if raw_row is None or all(
            (v is None or str(v).strip() == "") for v in raw_row.values()
        ):
            continue

        # Extra unmapped columns indicate malformed CSV row
        if None in raw_row:
            invalid_count += 1
            if len(warnings) < 10:
                warnings.append(f"Row {data_row_index}: Unexpected extra column(s).")
            continue

        row = {col: (raw_row.get(header_map[col]) or "").strip() for col in REQUIRED_COLUMNS}

        if any(not row[col] for col in REQUIRED_COLUMNS):
            invalid_count += 1
            if len(warnings) < 10:
                warnings.append(f"Row {data_row_index}: Missing or empty required value(s).")
            continue

        try:
            quantity_num = float(row["quantity"])
            if not math.isfinite(quantity_num) or quantity_num <= 0 or not quantity_num.is_integer():
                raise ValueError("quantity must be a positive integer")
            quantity = int(quantity_num)

            unit_price = float(row["unit_price"])
            if not math.isfinite(unit_price) or unit_price < 0:
                raise ValueError("unit_price cannot be negative")

            ts = parse_timestamp(row["timestamp"])
        except ValueError as exc:
            invalid_count += 1
            if len(warnings) < 10:
                warnings.append(f"Row {data_row_index}: Invalid value ({exc}).")
            continue

        valid_records.append(
            {
                "transaction_id": row["transaction_id"],
                "store_id": row["store_id"],
                "product_id": row["product_id"],
                "product_name": row["product_name"],
                "category": row["category"],
                "quantity": quantity,
                "unit_price": unit_price,
                "timestamp": ts,
                "revenue": quantity * unit_price,
            }
        )

    if not valid_records:
        if invalid_count > 0:
            detail = warnings[0] if warnings else "All rows contain invalid values."
            return [], invalid_count, warnings, f"No valid transaction records found. {detail}"
        return [], 0, [], "The uploaded CSV contains no transactions."

    return valid_records, invalid_count, warnings, None


# ==========================================
# PYTHON-BASED MAPREDUCE ENGINE
# ==========================================

def map_phase(records: List[Dict[str, Any]]) -> List[Tuple[str, float]]:
    """
    Map phase: emits (composite_key, numeric_value) pairs for each valid record,
    mirroring the logic of mapper.py for the deployed serverless runtime.
    """
    emitted: List[Tuple[str, float]] = []
    seen_txns = set()
    seen_store_txns = set()

    for rec in records:
        store = rec["store_id"]
        product = rec["product_name"]
        category = rec["category"]
        quantity = rec["quantity"]
        revenue = rec["revenue"]
        ts = rec["timestamp"]
        txn_id = rec["transaction_id"]

        hour = ts.strftime("%H")
        day = ts.strftime("%Y-%m-%d")

        emitted.append((f"STORE|{store}", revenue))
        emitted.append((f"PRODUCT|{product}", float(quantity)))
        emitted.append((f"PRODUCT_REVENUE|{product}", revenue))
        emitted.append((f"CATEGORY|{category}", revenue))
        emitted.append((f"HOUR|{hour}", revenue))
        emitted.append((f"DAY|{day}", revenue))
        emitted.append(("TOTAL|Revenue", revenue))

        if txn_id not in seen_txns:
            seen_txns.add(txn_id)
            emitted.append(("TOTAL|Transactions", 1.0))

        store_txn_key = (store, txn_id)
        if store_txn_key not in seen_store_txns:
            seen_store_txns.add(store_txn_key)
            emitted.append((f"STORE_TXN|{store}", 1.0))

    return emitted


def shuffle_and_sort(mapped_pairs: List[Tuple[str, float]]) -> List[Tuple[str, List[float]]]:
    """Shuffle and sort phase: groups emitted values by key in sorted key order."""
    grouped: Dict[str, List[float]] = defaultdict(list)
    for key, value in mapped_pairs:
        grouped[key].append(value)
    return sorted(grouped.items(), key=lambda item: item[0])


def reduce_phase(shuffled: List[Tuple[str, List[float]]]) -> Dict[str, float]:
    """Reduce phase: sums all values for each key, mirroring reducer.py."""
    return {key: sum(values) for key, values in shuffled}


# ==========================================
# IQR ANOMALY DETECTION & RECOMMENDATIONS
# ==========================================

def calculate_quartile(values: List[float], percentile: float) -> float:
    sorted_vals = sorted(values)
    position = (len(sorted_vals) - 1) * percentile
    lower = math.floor(position)
    upper = math.ceil(position)
    if lower == upper:
        return float(sorted_vals[lower])
    return float(
        sorted_vals[lower]
        + (sorted_vals[upper] - sorted_vals[lower]) * (position - lower)
    )


def detect_iqr_anomalies(
    items: List[Dict[str, Any]], metric: str, label: str
) -> List[Dict[str, Any]]:
    if len(items) < 4:
        return []

    values = [float(item["value"]) for item in items]
    q1 = calculate_quartile(values, 0.25)
    q3 = calculate_quartile(values, 0.75)
    iqr = q3 - q1

    lower_limit = q1 - (1.5 * iqr)
    upper_limit = q3 + (1.5 * iqr)

    anomalies = []
    for item in items:
        val = float(item["value"])
        if val < lower_limit or val > upper_limit:
            is_low = val < lower_limit
            anomalies.append(
                {
                    "name": item["name"],
                    "metric": metric,
                    "value": round(val, 2),
                    "direction": "LOW" if is_low else "HIGH",
                    "lowerLimit": round(lower_limit, 2),
                    "upperLimit": round(upper_limit, 2),
                    "explanation": (
                        f"{label} is below the statistical lower limit."
                        if is_low
                        else f"{label} exceeds the statistical upper limit."
                    ),
                }
            )
    return anomalies


def run_anomaly_detection(
    records: List[Dict[str, Any]],
    store_revenue: Dict[str, float],
    product_units: Dict[str, float],
) -> List[Dict[str, Any]]:
    if len(records) < 4:
        return []

    anomalies: List[Dict[str, Any]] = []

    # 1. Store revenue anomalies
    store_items = [{"name": k, "value": v} for k, v in store_revenue.items()]
    anomalies.extend(detect_iqr_anomalies(store_items, "Store Revenue", "Store revenue"))

    # 2. Store average transaction value anomalies
    store_orders: Dict[str, Dict[str, float]] = defaultdict(lambda: defaultdict(float))
    for rec in records:
        store_orders[rec["store_id"]][rec["transaction_id"]] += rec["revenue"]

    store_avg_items = [
        {"name": store, "value": sum(orders.values()) / len(orders)}
        for store, orders in store_orders.items()
        if orders
    ]
    anomalies.extend(
        detect_iqr_anomalies(
            store_avg_items,
            "Average Transaction Value",
            "Average transaction value",
        )
    )

    # 3. Product sales quantity anomalies
    product_items = [{"name": k, "value": v} for k, v in product_units.items()]
    anomalies.extend(
        detect_iqr_anomalies(
            product_items,
            "Product Sales Quantity",
            "Product sales quantity",
        )
    )

    return anomalies


def format_inr(value: float) -> str:
    return f"INR {value:,.2f}"


def generate_insights_and_recommendations(
    total_revenue: float,
    daily_list: List[Dict[str, Any]],
    stores_list: List[Dict[str, Any]],
    categories_list: List[Dict[str, Any]],
    products_list: List[Dict[str, Any]],
) -> Tuple[List[str], List[Dict[str, Any]], List[Dict[str, Any]]]:
    insights: List[str] = []
    recommendations: List[Dict[str, Any]] = []
    sales_alerts: List[Dict[str, Any]] = []

    # Best store insight
    if stores_list:
        best_store = max(stores_list, key=lambda x: x["value"])
        insights.append(
            f"Store {best_store['name']} leads in revenue with {format_inr(best_store['value'])}."
        )

    # Best category insight
    if categories_list and total_revenue > 0:
        best_cat = max(categories_list, key=lambda x: x["value"])
        share = (best_cat["value"] / total_revenue) * 100
        insights.append(
            f"{best_cat['name']} is the highest-revenue category, contributing {share:.2f}% of total revenue."
        )

    # Daily sales-drop alerts (>= 10% decline)
    for item in daily_list:
        change = item.get("changePercent")
        if change is not None and change <= -10:
            alert = {
                "date": item["name"],
                "revenue": item["value"],
                "changePercent": round(change, 2),
                "message": (
                    f"Revenue declined by {abs(change):.2f}% on {item['name']} "
                    "compared with the previous available day."
                ),
            }
            sales_alerts.append(alert)
            insights.append(f"Sales alert: {alert['message']}")
            recommendations.append(
                {
                    "priority": "HIGH",
                    "title": "Investigate Sales Decline",
                    "detail": f"Revenue declined by {abs(change):.2f}% on {item['name']}.",
                    "action": (
                        "Investigate possible changes in customer demand, stock availability, "
                        "operating conditions and promotional activity."
                    ),
                }
            )

    if not sales_alerts and len(daily_list) > 0:
        insights.append("No daily revenue decline of 10% or more was detected.")

    # Store performance recommendations
    if len(stores_list) > 1:
        sorted_stores = sorted(stores_list, key=lambda x: x["value"])
        lowest = sorted_stores[0]
        highest = sorted_stores[-1]
        avg_store_rev = sum(s["value"] for s in sorted_stores) / len(sorted_stores)

        if lowest["value"] < avg_store_rev * 0.85:
            recommendations.append(
                {
                    "priority": "HIGH",
                    "title": "Review Low-Performing Store",
                    "detail": (
                        f"Store {lowest['name']} generated {format_inr(lowest['value'])}, "
                        "below the average store revenue."
                    ),
                    "action": (
                        "Review local demand, product availability and promotional strategies. "
                        "Compare its operations with stronger-performing stores."
                    ),
                }
            )

        if highest["value"] > avg_store_rev * 1.15:
            recommendations.append(
                {
                    "priority": "LOW",
                    "title": "Replicate Successful Store Practices",
                    "detail": (
                        f"{highest['name']} generated {format_inr(highest['value'])}, "
                        "significantly above average store revenue."
                    ),
                    "action": (
                        "Study its product mix, sales patterns and operational practices "
                        "to identify strategies that could benefit other stores."
                    ),
                }
            )

    # Category concentration recommendation
    if categories_list and total_revenue > 0:
        top_cat = max(categories_list, key=lambda x: x["value"])
        share = (top_cat["value"] / total_revenue) * 100
        if share >= 40:
            recommendations.append(
                {
                    "priority": "MEDIUM",
                    "title": "Manage Category Revenue Concentration",
                    "detail": f"{top_cat['name']} contributes {share:.2f}% of total revenue.",
                    "action": (
                        "Prioritise availability and demand forecasting for this category "
                        "while developing other categories to diversify revenue."
                    ),
                }
            )

    # High-demand product recommendation
    if products_list:
        top_prod = max(products_list, key=lambda x: x["value"])
        recommendations.append(
            {
                "priority": "MEDIUM",
                "title": "Prioritise High-Demand Product",
                "detail": (
                    f"{top_prod['name']} is the highest-selling product with "
                    f"{int(top_prod['value']):,} units sold."
                ),
                "action": (
                    "Monitor stock levels, plan replenishment and evaluate whether "
                    "additional inventory is needed to meet demand."
                ),
            }
        )

    return insights, recommendations, sales_alerts


def run_python_mapreduce(
    records: List[Dict[str, Any]],
    filename: str = "retail_sales.csv",
    invalid_rows: int = 0,
    warnings: Optional[List[str]] = None,
) -> Tuple[Dict[str, Any], str]:
    """Execute full Python MapReduce pipeline and assemble dashboard analytics."""
    mapped = map_phase(records)
    shuffled = shuffle_and_sort(mapped)
    reduced = reduce_phase(shuffled)

    categories_map: Dict[str, float] = {}
    daily_map: Dict[str, float] = {}
    hourly_map: Dict[str, float] = {f"{h:02d}": 0.0 for h in range(24)}
    store_rev_map: Dict[str, float] = {}
    store_txn_map: Dict[str, int] = {}
    product_qty_map: Dict[str, float] = {}
    product_rev_map: Dict[str, float] = {}
    total_revenue = 0.0
    total_transactions = 0

    results_lines: List[str] = []

    for key, value in sorted(reduced.items()):
        record_type, name = key.split("|", 1)

        # Keep results.txt output compatible with local Hadoop output format
        if record_type != "STORE_TXN":
            results_lines.append(f"{record_type}|{name}\t{round(value)}")

        if record_type == "CATEGORY":
            categories_map[name] = value
        elif record_type == "DAY":
            daily_map[name] = value
        elif record_type == "HOUR":
            hourly_map[name] = value
        elif record_type == "STORE":
            store_rev_map[name] = value
        elif record_type == "STORE_TXN":
            store_txn_map[name] = int(value)
        elif record_type == "PRODUCT":
            product_qty_map[name] = value
        elif record_type == "PRODUCT_REVENUE":
            product_rev_map[name] = value
        elif record_type == "TOTAL":
            if name == "Revenue":
                total_revenue = value
            elif name == "Transactions":
                total_transactions = int(value)

    categories_list = sorted(
        [{"name": k, "value": round(v, 2)} for k, v in categories_map.items()],
        key=lambda x: x["value"],
        reverse=True,
    )

    daily_list: List[Dict[str, Any]] = []
    prev_val: Optional[float] = None
    for day_key in sorted(daily_map.keys()):
        val = round(daily_map[day_key], 2)
        change_pct = (
            round(((val - prev_val) / prev_val) * 100, 2)
            if prev_val is not None and prev_val > 0
            else None
        )
        daily_list.append({"name": day_key, "value": val, "changePercent": change_pct})
        prev_val = val

    hourly_list = [
        {"name": h, "value": round(hourly_map[h], 2)} for h in sorted(hourly_map.keys())
    ]

    stores_list = sorted(
        [
            {
                "name": k,
                "value": round(v, 2),
                "transactions": store_txn_map.get(k, 0),
                "averageOrder": (
                    round(v / store_txn_map[k], 2) if store_txn_map.get(k, 0) > 0 else 0.0
                ),
            }
            for k, v in store_rev_map.items()
        ],
        key=lambda x: x["value"],
        reverse=True,
    )

    products_list = sorted(
        [
            {
                "name": k,
                "value": int(v),
                "revenue": round(product_rev_map.get(k, 0.0), 2),
            }
            for k, v in product_qty_map.items()
        ],
        key=lambda x: x["value"],
        reverse=True,
    )

    product_revenue_list = sorted(
        [{"name": k, "value": round(v, 2)} for k, v in product_rev_map.items()],
        key=lambda x: x["value"],
        reverse=True,
    )

    avg_order = (
        round(total_revenue / total_transactions, 2) if total_transactions > 0 else 0.0
    )

    top_product = products_list[0] if products_list else None
    peak_hour_item = max(hourly_list, key=lambda x: x["value"]) if hourly_list else None
    peak_store_item = stores_list[0] if stores_list else None
    top_category_item = categories_list[0] if categories_list else None

    anomalies = run_anomaly_detection(records, store_rev_map, product_qty_map)
    insights, recommendations, sales_alerts = generate_insights_and_recommendations(
        total_revenue=total_revenue,
        daily_list=daily_list,
        stores_list=stores_list,
        categories_list=categories_list,
        products_list=products_list,
    )

    analytics = {
        "ok": True,
        "engine": ENGINE_NAME,
        "engineLabel": ENGINE_LABEL,
        "filename": filename,
        "processedAt": datetime.utcnow().isoformat() + "Z",
        "validation": {
            "validRows": len(records),
            "invalidRows": invalid_rows,
            "warnings": warnings or [],
        },
        "summary": {
            "totalRevenue": round(total_revenue, 2),
            "totalTransactions": total_transactions,
            "averageOrderValue": avg_order,
            "validRows": len(records),
            "invalidRows": invalid_rows,
            "topProduct": top_product["name"] if top_product else None,
            "topProductUnits": top_product["value"] if top_product else 0,
            "peakHour": peak_hour_item["name"] if peak_hour_item else None,
            "peakStore": peak_store_item["name"] if peak_store_item else None,
            "topCategory": top_category_item["name"] if top_category_item else None,
        },
        "categories": categories_list,
        "daily": daily_list,
        "hourly": hourly_list,
        "stores": stores_list,
        "products": products_list,
        "productRevenue": product_revenue_list,
        "anomalies": anomalies,
        "salesAlerts": sales_alerts,
        "recommendations": recommendations,
        "insights": insights,
    }

    return analytics, "\n".join(results_lines) + "\n"


def load_default_dataset_analytics() -> Tuple[Dict[str, Any], str]:
    if not DEFAULT_DATASET_FILE.exists():
        raise FileNotFoundError(
            f"Default dataset not found at {DEFAULT_DATASET_FILE.name}."
        )

    mtime = DEFAULT_DATASET_FILE.stat().st_mtime
    if _default_cache["mtime"] == mtime and _default_cache["analytics"] is not None:
        return _default_cache["analytics"], _default_cache["results_txt"]

    content = DEFAULT_DATASET_FILE.read_bytes()
    records, invalid_rows, warnings, error = validate_and_parse_csv(content)
    if error:
        raise ValueError(error)

    analytics, results_txt = run_python_mapreduce(
        records,
        filename=DEFAULT_DATASET_FILE.name,
        invalid_rows=invalid_rows,
        warnings=warnings,
    )
    _default_cache["mtime"] = mtime
    _default_cache["analytics"] = analytics
    _default_cache["results_txt"] = results_txt
    return analytics, results_txt


# ==========================================
# REPORT CSV BUILDER
# ==========================================

def build_report_csv(report_type: str, data: Dict[str, Any]) -> Tuple[str, str]:
    output = io.StringIO()
    writer = csv.writer(output)

    if report_type == "stores":
        writer.writerow(["Store ID", "Revenue", "Transactions", "Average Order Value"])
        for row in data.get("stores", []):
            writer.writerow(
                [
                    row.get("name", ""),
                    row.get("value", 0),
                    row.get("transactions", 0),
                    row.get("averageOrder", 0),
                ]
            )
        filename = "store_performance_report.csv"

    elif report_type == "products":
        writer.writerow(["Product", "Units Sold", "Revenue"])
        for row in data.get("products", []):
            writer.writerow(
                [row.get("name", ""), row.get("value", 0), row.get("revenue", 0)]
            )
        filename = "product_performance_report.csv"

    elif report_type == "categories":
        cats = data.get("categories", [])
        total = sum(float(c.get("value", 0)) for c in cats)
        writer.writerow(["Category", "Revenue", "Revenue Share (%)"])
        for row in cats:
            val = float(row.get("value", 0))
            share = round((val / total) * 100, 2) if total > 0 else 0
            writer.writerow([row.get("name", ""), val, share])
        filename = "category_analysis_report.csv"

    elif report_type == "daily":
        writer.writerow(["Date", "Revenue", "Change (%)"])
        for row in data.get("daily", []):
            chg = row.get("changePercent")
            writer.writerow(
                [
                    row.get("name", ""),
                    row.get("value", 0),
                    "N/A" if chg is None else f"{float(chg):.2f}",
                ]
            )
        filename = "daily_sales_report.csv"

    elif report_type == "anomalies":
        writer.writerow(
            [
                "Name",
                "Metric",
                "Actual Value",
                "Direction",
                "Lower Limit",
                "Upper Limit",
                "Explanation",
            ]
        )
        for item in data.get("anomalies", []):
            writer.writerow(
                [
                    item.get("name", ""),
                    item.get("metric", ""),
                    item.get("value", 0),
                    item.get("direction", ""),
                    item.get("lowerLimit", 0),
                    item.get("upperLimit", 0),
                    item.get("explanation", ""),
                ]
            )
        filename = "anomaly_detection_report.csv"

    elif report_type == "recommendations":
        writer.writerow(["Priority", "Title", "Details", "Recommended Action"])
        for item in data.get("recommendations", []):
            writer.writerow(
                [
                    item.get("priority", ""),
                    item.get("title", ""),
                    item.get("detail", ""),
                    item.get("action", ""),
                ]
            )
        filename = "business_recommendations_report.csv"

    elif report_type == "sales_alerts":
        writer.writerow(["Date", "Revenue", "Change (%)", "Message"])
        for item in data.get("salesAlerts", []):
            writer.writerow(
                [
                    item.get("date", ""),
                    item.get("revenue", 0),
                    item.get("changePercent", 0),
                    item.get("message", ""),
                ]
            )
        filename = "sales_drop_alerts.csv"

    else:
        raise HTTPException(status_code=400, detail=f"Unsupported report type: {report_type}")

    return filename, "\ufeff" + output.getvalue()


# ==========================================
# API ENDPOINTS
# ==========================================

@app.get("/api/health")
def health_check():
    return {
        "ok": True,
        "engine": ENGINE_NAME,
        "engineLabel": ENGINE_LABEL,
        "defaultDatasetAvailable": DEFAULT_DATASET_FILE.exists(),
        "maxUploadBytes": MAX_UPLOAD_BYTES,
    }


@app.get("/api/hdfs")
def hdfs_status():
    return {
        "connected": False,
        "engine": ENGINE_NAME,
        "message": (
            "Deployed mode uses Python-based MapReduce processing on Vercel serverless. "
            "Apache Hadoop and HDFS are available when running server.py locally."
        ),
    }


@app.get("/api/job-status")
def job_status():
    return {
        "status": "completed",
        "engine": ENGINE_NAME,
        "message": "Serverless mode processes uploaded datasets immediately using Python MapReduce.",
    }


@app.get("/api/data")
def get_default_data():
    try:
        analytics, _ = load_default_dataset_analytics()
        return analytics
    except FileNotFoundError as exc:
        return JSONResponse(status_code=404, content={"ok": False, "message": str(exc)})
    except Exception as exc:
        return JSONResponse(status_code=500, content={"ok": False, "message": str(exc)})


@app.post("/api/upload-csv")
async def upload_and_process_json(request: Request):
    """
    Accept JSON payload: { "filename": "data.csv", "content": "<csv text>" }
    OR multipart/form-data file upload.
    Validates the CSV and executes Python MapReduce in a single stateless request.
    """
    content_type = request.headers.get("content-type", "")

    if "multipart/form-data" in content_type:
        form = await request.form()
        uploaded = form.get("file")
        if uploaded is None or not hasattr(uploaded, "read"):
            return JSONResponse(
                status_code=400,
                content={"ok": False, "message": "No CSV file provided."},
            )
        filename = getattr(uploaded, "filename", "uploaded.csv") or "uploaded.csv"
        raw_bytes = await uploaded.read()
    else:
        body = await request.body()
        if len(body) > MAX_UPLOAD_BYTES + 256 * 1024:
            return JSONResponse(
                status_code=413,
                content={
                    "ok": False,
                    "message": "Upload exceeds the 4 MB serverless request limit.",
                },
            )
        try:
            import json

            payload = json.loads(body.decode("utf-8"))
        except Exception:
            return JSONResponse(
                status_code=400,
                content={"ok": False, "message": "Invalid JSON upload payload."},
            )

        filename = str(payload.get("filename") or "uploaded.csv")
        text_content = payload.get("content")
        if not isinstance(text_content, str):
            return JSONResponse(
                status_code=400,
                content={"ok": False, "message": "Invalid CSV content."},
            )
        raw_bytes = text_content.encode("utf-8")

    return _process_uploaded_csv(filename, raw_bytes)


@app.post("/api/process")
async def process_uploaded_file(file: UploadFile = File(...)):
    """Multipart CSV upload endpoint returning full Python MapReduce analytics."""
    raw_bytes = await file.read()
    return _process_uploaded_csv(file.filename or "uploaded.csv", raw_bytes)


def _process_uploaded_csv(filename: str, raw_bytes: bytes) -> JSONResponse:
    if not filename.lower().endswith(".csv"):
        return JSONResponse(
            status_code=400,
            content={"ok": False, "message": "Please upload a CSV file."},
        )

    if len(raw_bytes) > MAX_UPLOAD_BYTES:
        return JSONResponse(
            status_code=413,
            content={
                "ok": False,
                "message": "Upload exceeds the 4 MB serverless limit. Use a smaller CSV or run locally with server.py for large Hadoop jobs.",
            },
        )

    records, invalid_rows, warnings, error = validate_and_parse_csv(raw_bytes)
    if error:
        return JSONResponse(
            status_code=400,
            content={
                "ok": False,
                "message": error,
                "validation": {
                    "validRows": 0,
                    "invalidRows": invalid_rows,
                    "warnings": warnings,
                },
            },
        )

    analytics, _ = run_python_mapreduce(
        records,
        filename=filename,
        invalid_rows=invalid_rows,
        warnings=warnings,
    )
    analytics["message"] = (
        f"CSV processed successfully with Python MapReduce. "
        f"{len(records):,} valid row(s)"
        + (f", {invalid_rows:,} invalid row(s) skipped." if invalid_rows else ".")
    )
    return JSONResponse(status_code=200, content=analytics)


@app.post("/api/report/{report_type}")
async def generate_report_download(report_type: str, request: Request):
    """Generate a downloadable CSV report from provided analytics (stateless) or default dataset."""
    try:
        body = await request.body()
        if body and body.strip():
            import json

            data = json.loads(body.decode("utf-8"))
        else:
            data, _ = load_default_dataset_analytics()
    except Exception as exc:
        return JSONResponse(status_code=400, content={"ok": False, "message": str(exc)})

    filename, csv_content = build_report_csv(report_type, data)
    return StreamingResponse(
        iter([csv_content.encode("utf-8")]),
        media_type="text/csv; charset=utf-8",
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )


@app.get("/api/download/{filename}")
def download_file(filename: str):
    """Serve downloadable default dataset or computed MapReduce results text."""
    if filename == "retail_sales.csv":
        if not DEFAULT_DATASET_FILE.exists():
            return JSONResponse(
                status_code=404,
                content={"ok": False, "message": "Default dataset not found."},
            )
        return FileResponse(
            path=str(DEFAULT_DATASET_FILE),
            media_type="text/csv; charset=utf-8",
            filename="retail_sales.csv",
        )

    if filename == "results.txt":
        _, results_txt = load_default_dataset_analytics()
        return PlainTextResponse(
            content=results_txt,
            headers={"Content-Disposition": 'attachment; filename="results.txt"'},
        )

    return JSONResponse(
        status_code=404,
        content={"ok": False, "message": f"Requested file not found: {filename}"},
    )
