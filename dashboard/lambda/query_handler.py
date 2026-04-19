"""Lambda handler for the Data Platform Dashboard.
Handles 3 request types:
  - athena: Run SQL queries against Gold layer
  - glue_runs: Fetch Glue job runs and crawler status
  - data_sources: Fetch Bronze layer S3 metadata
"""
import json
import os
import time
import boto3

REGION = os.environ.get("AWS_REGION", "ap-southeast-2")
DATABASE = os.environ.get("ATHENA_DATABASE", "data_platform_gold")
WORKGROUP = os.environ.get("ATHENA_WORKGROUP", "data-platform-demo")
BUCKET = os.environ.get("S3_BUCKET", "")

athena = boto3.client("athena", region_name=REGION)
glue = boto3.client("glue", region_name=REGION)
s3 = boto3.client("s3", region_name=REGION)

HEADERS = {
    "Content-Type": "application/json",
    "Access-Control-Allow-Origin": "*",
    "Access-Control-Allow-Headers": "Content-Type",
    "Access-Control-Allow-Methods": "POST,OPTIONS",
}

BLOCKED_WORDS = {"DROP", "DELETE", "INSERT", "UPDATE", "ALTER", "CREATE", "TRUNCATE"}


def ok(body):
    return {"statusCode": 200, "headers": HEADERS, "body": json.dumps(body)}


def err(msg, code=400):
    return {"statusCode": code, "headers": HEADERS, "body": json.dumps({"error": msg})}


def run_athena_query(query):
    upper_tokens = set(query.upper().split())
    for word in BLOCKED_WORDS:
        if word in upper_tokens:
            return None, f"Operation '{word}' is not allowed"

    start = time.time()
    response = athena.start_query_execution(
        QueryString=query,
        QueryExecutionContext={"Database": DATABASE},
        WorkGroup=WORKGROUP,
    )
    qid = response["QueryExecutionId"]

    while True:
        result = athena.get_query_execution(QueryExecutionId=qid)
        state = result["QueryExecution"]["Status"]["State"]
        if state in ("SUCCEEDED", "FAILED", "CANCELLED"):
            break
        time.sleep(0.5)

    if state != "SUCCEEDED":
        error = result["QueryExecution"]["Status"].get("StateChangeReason", "Unknown")
        return None, error

    paginator = athena.get_paginator("get_query_results")
    rows = []
    columns = None
    count = 0

    for page in paginator.paginate(QueryExecutionId=qid, PaginationConfig={"MaxItems": 501}):
        rs = page["ResultSet"]
        if columns is None:
            columns = [c["Label"] for c in rs["ResultSetMetadata"]["ColumnInfo"]]
        for row in rs["Rows"]:
            count += 1
            if count == 1:
                continue
            if count > 500:
                break
            values = [f.get("VarCharValue", None) for f in row["Data"]]
            rows.append(dict(zip(columns, values)))

    duration = round(time.time() - start, 1)
    return {"rows": rows, "columns": columns, "duration": duration}, None


def get_glue_runs():
    result = {"job_runs": [], "crawler": {}}

    try:
        response = glue.get_job_runs(JobName="silver-to-gold-etl", MaxResults=10)
        for r in response.get("JobRuns", []):
            result["job_runs"].append({
                "id": r["Id"],
                "status": r["JobRunState"],
                "started": r["StartedOn"].isoformat() if r.get("StartedOn") else "-",
                "completed": r["CompletedOn"].isoformat() if r.get("CompletedOn") else "-",
                "duration": r.get("ExecutionTime", 0),
                "workers": r.get("NumberOfWorkers", "-"),
                "version": r.get("GlueVersion", "-"),
                "error": r.get("ErrorMessage", ""),
            })
    except Exception as e:
        result["job_error"] = str(e)

    try:
        crawler = glue.get_crawler(Name="gold-table-crawler")["Crawler"]
        last = crawler.get("LastCrawl", {})

        # Get actual table count from catalog (not just last crawl changes)
        try:
            tables = glue.get_tables(DatabaseName="data_platform_gold")["TableList"]
            table_count = len(tables)
            table_names = [t["Name"] for t in tables]
        except Exception:
            table_count = 0
            table_names = []

        result["crawler"] = {
            "state": crawler.get("State", "UNKNOWN"),
            "last_status": last.get("Status", "-"),
            "tables_in_catalog": table_count,
            "table_names": ", ".join(table_names) if table_names else "-",
            "last_crawl_created": last.get("TablesCreated", 0),
            "last_crawl_updated": last.get("TablesUpdated", 0),
        }
    except Exception as e:
        result["crawler_error"] = str(e)

    return result


def get_data_sources():
    sources = {}
    prefixes = {
        "postgresql": {"prefix": "bronze/postgresql/", "name": "PostgreSQL (OLTP)", "type": "Database (CDC via DMS)"},
        "stripe_api": {"prefix": "bronze/stripe_api/", "name": "Stripe API", "type": "REST API (Lambda)"},
        "sftp_fraud_flags": {"prefix": "bronze/sftp_fraud_flags/", "name": "SFTP Fraud Flags", "type": "SFTP (Transfer Family)"},
    }

    for key, info in prefixes.items():
        total_size = 0
        file_count = 0
        files = []
        paginator = s3.get_paginator("list_objects_v2")

        for page in paginator.paginate(Bucket=BUCKET, Prefix=info["prefix"]):
            for obj in page.get("Contents", []):
                if obj["Key"] == info["prefix"]:
                    continue
                file_count += 1
                total_size += obj["Size"]
                if len(files) < 20:
                    files.append({
                        "name": obj["Key"].split("/")[-1],
                        "size_kb": round(obj["Size"] / 1024, 1),
                        "modified": obj["LastModified"].isoformat(),
                    })

        sources[key] = {
            "name": info["name"],
            "type": info["type"],
            "file_count": file_count,
            "total_size_mb": round(total_size / 1048576, 1),
            "files": files,
        }

    return sources


def handler(event, context):
    if event.get("requestContext", {}).get("http", {}).get("method") == "OPTIONS":
        return ok({})

    try:
        body = json.loads(event.get("body", "{}"))
        req_type = body.get("type", "athena")

        if req_type == "athena":
            query = body.get("query", "").strip()
            if not query:
                return err("No query provided")
            data, error = run_athena_query(query)
            if error:
                return err(error)
            return ok(data)

        elif req_type == "glue_runs":
            return ok(get_glue_runs())

        elif req_type == "data_sources":
            return ok(get_data_sources())

        else:
            return err(f"Unknown request type: {req_type}")

    except Exception as e:
        return err(str(e), 500)
