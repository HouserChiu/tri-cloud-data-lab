#!/usr/bin/env python3
"""Electricity-data agent on top of the tri-cloud lab.

Tool-calling agent (Workers AI GLM-4.7-Flash) over the lab's gold layer.
Numbers come ONLY from tool results; the model picks tools and writes prose.

Data source (honest scope): the three clouds' gold tables live in free-tier
lab accounts and are not reachable from every machine, so this agent rebuilds
each cloud's gold table locally from electricity_sample.csv by replaying the
exact pipeline logic committed in this repo (filter/dedup order per cloud +
the MERGE upsert demo). The rebuilt totals match the verified cloud results
in README.md exactly (AWS/GCP 16,801 rows / 23,673.916 kWh post-MERGE;
Azure 16,800 / 23,672.621). Swap `load_gold()` for Athena/BigQuery/Synapse
queries to point the same tools at the live cloud tables.

Usage:
  python3 agent/electricity_agent.py "What is the total electricity usage?"
  python3 agent/electricity_agent.py --demo
  python3 agent/electricity_agent.py --tools-only "compare the three clouds"

LLM access: set CF_ACCOUNT_ID + CF_API_TOKEN (Workers AI), or run inside
Muse where the custom.cloudflare-deploy connector supplies the credential.
Without either, --tools-only still exercises the full tool layer.
"""
import csv
import json
import os
import sys
import urllib.request
from collections import defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
CSV_PATH = ROOT / "electricity_sample.csv"
MODEL = "@cf/zai-org/glm-4.7-flash"
MAX_TOOL_ROUNDS = 3

# ---------------------------------------------------------------- data layer
def _valid(kwh):
    return kwh is not None and 0 <= kwh <= 100  # repo cleaning rule


def _live_rows(cloud):
    """Optional live gold rows {(meter,time):kwh} from the real cloud table.

    Enabled per cloud by env vars (see docs/live-cloud-access.md); returns
    None when not configured, so the local replay below stays the default.
    Read-only credentials only; queries are plain SELECTs of the gold table.
      AWS:   ATHENA_DATABASE, ATHENA_TABLE, ATHENA_OUTPUT (s3://...),
             AWS_REGION + standard AWS credential chain (boto3)
      GCP:   BIGQUERY_TABLE (project.dataset.table) + ADC (google-cloud-bigquery)
      Azure: SYNAPSE_CONNECTION_STRING (ODBC, read-only login) +
             SYNAPSE_GOLD_VIEW (pyodbc)
    """
    if cloud == "aws" and os.environ.get("ATHENA_TABLE"):
        import boto3  # optional dependency, only when live mode is on
        athena = boto3.client("athena", region_name=os.environ.get("AWS_REGION"))
        q = (f"SELECT meter_id, reading_time, kwh FROM "
             f"{os.environ.get('ATHENA_DATABASE','default')}."
             f"{os.environ['ATHENA_TABLE']}")
        start_kwargs = {
            "QueryString": q,
            "ResultConfiguration": {"OutputLocation": os.environ["ATHENA_OUTPUT"]},
        }
        if os.environ.get("ATHENA_DATABASE"):
            start_kwargs["QueryExecutionContext"] = {
                "Database": os.environ["ATHENA_DATABASE"]}
        run = athena.start_query_execution(**start_kwargs)
        qid = run["QueryExecutionId"]
        while True:
            status = athena.get_query_execution(
                QueryExecutionId=qid)["QueryExecution"]["Status"]
            state = status["State"]
            if state == "SUCCEEDED":
                break
            if state in ("FAILED", "CANCELLED"):
                reason = status.get("StateChangeReason", "")
                athena_error = status.get("AthenaError", {})
                raise RuntimeError(
                    f"Athena query {state} (id={qid}): {reason} "
                    f"AthenaError={athena_error}")
        rows, token = {}, None
        while True:
            page = athena.get_query_results(QueryExecutionId=qid,
                                            **({"NextToken": token} if token else {}))
            for r in page["ResultSet"]["Rows"][1:]:  # skip header
                m, ts, kwh = (c.get("VarCharValue") for c in r["Data"])
                rows[(m, ts)] = float(kwh)
            token = page.get("NextToken")
            if not token:
                return rows
    if cloud == "gcp" and os.environ.get("BIGQUERY_TABLE"):
        from google.cloud import bigquery  # optional dependency
        client = bigquery.Client()
        job = client.query(
            f"SELECT meter_id, reading_time, kwh FROM "
            f"`{os.environ['BIGQUERY_TABLE']}`")
        return {(r.meter_id, str(r.reading_time)): float(r.kwh) for r in job}
    if cloud == "azure" and os.environ.get("SYNAPSE_CONNECTION_STRING"):
        import pyodbc  # optional dependency
        view = os.environ.get("SYNAPSE_GOLD_VIEW", "dbo.gold_electricity")
        with pyodbc.connect(os.environ["SYNAPSE_CONNECTION_STRING"]) as conn:
            cur = conn.execute(f"SELECT meter_id, reading_time, kwh FROM {view}")
            return {(m, str(ts)): float(kwh) for m, ts, kwh in cur}
    return None


def load_gold(cloud):
    live = _live_rows(cloud)
    if live is not None:
        return live
    return _replay_gold(cloud)


def _replay_gold(cloud):
    """Replay one cloud's pipeline: bronze CSV -> gold rows {(meter,time):kwh}.

    AWS/GCP: filter invalid rows FIRST, then dedupe (correct order).
    Azure variant observed in the lab: dedupe first with arbitrary keep,
    which drops the valid M0004 row sharing a key with the 9999 outlier.
    Both then apply the MERGE demo (update M0001 -> 1.23, insert M999999 3.45).
    """
    rows = []
    with open(CSV_PATH, newline="") as f:
        for r in csv.DictReader(f):
            try:
                kwh = float(r["kwh"])
            except (TypeError, ValueError):
                kwh = None
            rows.append((r["meter_id"], r["reading_time"], kwh))

    gold = {}
    if cloud == "azure":
        for meter, ts, kwh in rows:  # dedup first, first occurrence wins
            gold.setdefault((meter, ts), kwh)
        gold = {k: v for k, v in gold.items() if _valid(v)}
    else:  # aws, gcp
        for meter, ts, kwh in rows:  # filter first, then dedup
            if _valid(kwh):
                gold.setdefault((meter, ts), kwh)

    # MERGE upsert demo committed in azure/day3-cleaning-delta.py + gcp SQL
    gold[("M0001", "2026-12-01 00:00:00")] = 1.23
    gold[("M999999", "2026-12-01 00:00:00")] = 3.45
    return gold


GOLD = {c: load_gold(c) for c in ("aws", "gcp", "azure")}

# --------------------------------------------------------------------- tools
def query_electricity(cloud="aws", aggregation="total"):
    """Totals/counts/daily/top-meter from one cloud's gold table."""
    if cloud not in GOLD:
        return {"error": f"unknown cloud {cloud!r}; use aws, gcp or azure"}
    gold = GOLD[cloud]
    total = round(sum(gold.values()), 3)
    if aggregation == "total":
        return {"cloud": cloud, "rows": len(gold), "total_kwh": total,
                "source": "local replay of committed pipeline logic; "
                          "matches verified cloud gold (README.md)"}
    if aggregation == "daily":
        daily = defaultdict(float)
        for (_, ts), kwh in gold.items():
            daily[ts[:10]] += kwh
        days = {d: round(v, 3) for d, v in sorted(daily.items())}
        peak = max(days, key=days.get)
        return {"cloud": cloud, "daily_kwh": days,
                "peak_day": peak, "peak_day_kwh": days[peak]}
    if aggregation == "top_meter":
        per = defaultdict(float)
        for (meter, _), kwh in gold.items():
            per[meter] += kwh
        meter, kwh = max(per.items(), key=lambda kv: kv[1])
        return {"cloud": cloud, "top_meter": meter, "top_meter_kwh": round(kwh, 3)}
    return {"error": f"unknown aggregation {aggregation!r}; "
                     "use total, daily or top_meter"}


def compare_clouds():
    """Cross-cloud reconciliation of the gold layer, incl. the Azure gap."""
    out = {c: query_electricity(c, "total") for c in ("aws", "gcp", "azure")}
    out["aws_gcp_identical"] = (
        out["aws"]["rows"] == out["gcp"]["rows"]
        and out["aws"]["total_kwh"] == out["gcp"]["total_kwh"])
    out["azure_difference"] = {
        "rows": out["aws"]["rows"] - out["azure"]["rows"],
        "kwh": round(out["aws"]["total_kwh"] - out["azure"]["total_kwh"], 3),
        "explanation": (
            "Azure variant deduplicated BEFORE filtering invalid rows. "
            "Meter M0004 at 2026-12-05 08:00 has two rows sharing the key: "
            "an outlier 9999.0 and a valid 1.295 kWh. Dedup-first kept the "
            "outlier, the filter then removed it, and the valid 1.295 kWh "
            "row was lost. Filter-first (AWS/GCP) keeps it. Lesson: filter "
            "invalid rows first, then deduplicate."),
    }
    return out


def explain_pipeline(layer="gold"):
    """What each medallion layer does, per cloud."""
    layers = {
        "bronze": "Raw landing: electricity_sample.csv (16,804 rows, planted "
                  "duplicates/null/negative/outlier) in ADLS Gen2 / S3 / GCS. "
                  "No cleaning; schema-on-read.",
        "silver": "Typed Parquet: ADF copy (Azure), Glue crawler+ETL (AWS), "
                  "BigQuery load + EXPORT Parquet (GCP). Same columns, "
                  "explicit types.",
        "gold": "Clean Delta/native table: filter kwh in [0,100] and non-null "
                "keys, dedupe on (meter_id, reading_time), then MERGE upsert "
                "demo. Query via Synapse serverless / Athena / BigQuery. "
                "16,801 rows post-MERGE on AWS/GCP, 16,800 on Azure variant.",
    }
    if layer not in layers:
        return {"error": f"unknown layer {layer!r}; use bronze, silver or gold"}
    return {"layer": layer, "description": layers[layer]}


TOOLS = {
    "query_electricity": query_electricity,
    "compare_clouds": compare_clouds,
    "explain_pipeline": explain_pipeline,
}

TOOL_SCHEMAS = [
    {"type": "function", "function": {
        "name": "query_electricity",
        "description": "Query one cloud's gold electricity table: total kWh "
                       "and row count, daily totals with peak day, or top meter.",
        "parameters": {"type": "object", "properties": {
            "cloud": {"type": "string", "enum": ["aws", "gcp", "azure"]},
            "aggregation": {"type": "string",
                            "enum": ["total", "daily", "top_meter"]}},
            "required": ["cloud", "aggregation"]}}},
    {"type": "function", "function": {
        "name": "compare_clouds",
        "description": "Reconcile gold totals across AWS/GCP/Azure and explain "
                       "any difference.",
        "parameters": {"type": "object", "properties": {}}}},
    {"type": "function", "function": {
        "name": "explain_pipeline",
        "description": "Explain one medallion layer (bronze/silver/gold) of "
                       "the tri-cloud pipeline.",
        "parameters": {"type": "object", "properties": {
            "layer": {"type": "string", "enum": ["bronze", "silver", "gold"]}},
            "required": ["layer"]}}},
]

SYSTEM = (
    "You are an electricity-data agent for a tri-cloud data lab (Azure/AWS/GCP, "
    "free-tier lab data, not production). Answer ONLY from tool results; never "
    "invent numbers or do arithmetic the tools did not do (never sum across "
    "clouds — they hold the same data). If a tool returns an error or no "
    "data, say so. Reply in "
    "the user's language. Keep answers short and cite the cloud and unit (kWh)."
)

# ------------------------------------------------------------------ LLM call
def call_llm(messages):
    """Workers AI chat completion with tool calling. Raises if no credential."""
    account = os.environ.get("CF_ACCOUNT_ID", "a7a742b6369fd624f011fcf2ca10d134")
    url = f"https://api.cloudflare.com/client/v4/accounts/{account}/ai/run/{MODEL}"
    body = json.dumps({"messages": messages, "tools": TOOL_SCHEMAS,
                       "max_tokens": 800}).encode()
    req = urllib.request.Request(url, data=body, method="POST",
                                 headers={"Content-Type": "application/json"})
    token = os.environ.get("CF_API_TOKEN")
    if token:
        req.add_header("Authorization", f"Bearer {token}")
    else:  # Muse environment: credential via registered connector surrogate
        sys.path.insert(0, "/opt/muse/skills/custom-connector-setup/bin")
        from dynamic_credentials import add_surrogate_to_request
        add_surrogate_to_request(req, "custom.cloudflare-deploy",
                                 allowed_hosts=["api.cloudflare.com"])
    with urllib.request.urlopen(req, timeout=120) as r:
        return json.loads(r.read())["result"]


def ask(question):
    messages = [{"role": "system", "content": SYSTEM},
                {"role": "user", "content": question}]
    for _ in range(MAX_TOOL_ROUNDS + 1):
        msg = call_llm(messages)["choices"][0]["message"]
        calls = msg.get("tool_calls") or []
        if not calls:
            return msg.get("content") or ""
        messages.append({"role": "assistant", "content": msg.get("content"),
                         "tool_calls": calls})
        for call in calls:
            fn = call["function"]
            args = json.loads(fn.get("arguments") or "{}")
            result = TOOLS[fn["name"]](**args)
            print(f"  [tool] {fn['name']}({args}) -> {json.dumps(result)[:300]}")
            messages.append({"role": "tool", "tool_call_id": call["id"],
                             "name": fn["name"], "content": json.dumps(result)})
    return "Tool round limit reached."


def tools_only(question):
    """Deterministic routing when no LLM credential is available."""
    q = question.lower()
    if any(w in q for w in ("compar", "consist", "一致", "对比", "对账")):
        return compare_clouds()
    if any(w in q for w in ("peak", "highest", "daily", "最高", "每天")):
        return query_electricity("aws", "daily")
    if any(w in q for w in ("bronze", "silver", "gold", "pipeline", "架构")):
        layer = next((l for l in ("bronze", "silver", "gold") if l in q), "gold")
        return explain_pipeline(layer)
    cloud = next((c for c in ("azure", "gcp", "aws") if c in q), "aws")
    return query_electricity(cloud, "total")


DEMO = [
    "What is the total electricity usage in the gold layer?",
    "Are the three clouds consistent? Explain any difference.",
    "Which day had the highest electricity usage?",
    "三云结果一致吗？Azure 为什么差一行？",
]

if __name__ == "__main__":
    args = sys.argv[1:]
    if args == ["--demo"]:
        for q in DEMO:
            print(f"\nQ: {q}")
            print(f"A: {ask(q)}")
    elif args and args[0] == "--tools-only":
        print(json.dumps(tools_only(" ".join(args[1:])), indent=2, ensure_ascii=False))
    elif args:
        print(ask(" ".join(args)))
    else:
        print(__doc__)
