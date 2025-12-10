# spark_job.py
import os
import json
import csv
import requests

from pyspark import SparkConf, SparkContext

# ---- Configs ----
WEATHER_API_KEY = os.getenv("WEATHER_API_KEY", "")
WEATHER_API_URL = "https://api.openweathermap.org/data/2.5/weather"

# Use the ROOT CSV (since your root file has data)
ROUTES_CSV = os.getenv("ROUTES_CSV", "routes_200.csv")

# Airports CSV inside data/
AIRPORTS_CSV = os.getenv("AIRPORTS_CSV", "data/airports.csv")


def create_spark(app_name="AirlineRouteOptimizer", ui_port=4040):
    """
    Create SparkContext ONLY (no SparkSession / SQLContext)
    This is enough to show Spark Web UI and avoids the SparkSession constructor issue.
    """
    conf = SparkConf().setAppName(app_name).setMaster("local[*]")
    conf.set("spark.ui.enabled", "true")
    conf.set("spark.ui.port", str(ui_port))
    sc = SparkContext.getOrCreate(conf)
    # We don't actually need to return sc for our logic, but we keep it alive
    return sc


def load_airport_meta():
    # returns dict code -> {lat, lon}
    meta = {}
    with open(AIRPORTS_CSV, "r") as f:
        header = f.readline().strip()
        for line in f:
            line = line.strip()
            if not line:
                continue
            code, lat, lon = line.split(",")
            meta[code] = {"lat": float(lat), "lon": float(lon)}
    return meta


def fetch_weather_for_airports(airport_codes, airport_meta):
    """
    Fetch weather once per unique airport. Returns {code: {'severity': float, 'raw': json_or_None}}
    Severity heuristic: wind*0.7 + rain*2 + clouds/10 (bounded)
    """
    out = {}

    # If no API key, use dummy moderate values
    if not WEATHER_API_KEY:
        for a in airport_codes:
            out[a] = {"severity": 2.0, "raw": None}
        return out

    for code in airport_codes:
        meta = airport_meta.get(code)
        if not meta:
            out[code] = {"severity": 2.0, "raw": None}
            continue

        params = {
            "lat": meta["lat"],
            "lon": meta["lon"],
            "appid": WEATHER_API_KEY,
            "units": "metric",
        }
        try:
            r = requests.get(WEATHER_API_URL, params=params, timeout=6)
            j = r.json()
            wind = j.get("wind", {}).get("speed", 0.0)
            rain = 0.0
            if "rain" in j:
                rain = j["rain"].get("1h", j["rain"].get("3h", 0.0))
            clouds = j.get("clouds", {}).get("all", 0)
            severity = min(10.0, wind * 0.7 + rain * 2.0 + (clouds / 10.0))
            out[code] = {"severity": float(severity), "raw": j}
        except Exception:
            out[code] = {"severity": 3.0, "raw": None}
    return out


def score_routes(source, destination, top_k=5):
    """
    Pure Python scoring using CSV + weather.
    No Spark DataFrames here (to avoid SparkSession issues).
    """

    # ----- 1. Read routes from CSV -----
    routes = []
    with open(ROUTES_CSV, newline="") as f:
        reader = csv.DictReader(f)
        for row in reader:
            if row.get("source_airport") == source and row.get("destination_airport") == destination:
                routes.append(row)

    if not routes:
        return []

    # ----- 2. Build route_list and collect unique airports -----
    for r in routes:
        seq = r.get("route_sequence", "")
        r["route_list"] = seq.split("-") if seq else []

    unique_airports = sorted({a for r in routes for a in r["route_list"] if a})

    airport_meta = load_airport_meta()
    airport_weather = fetch_weather_for_airports(unique_airports, airport_meta)

    # ----- 3. Compute score per route -----
    def compute_score(route_list):
        try:
            sev = []
            for a in route_list:
                info = airport_weather.get(a, {"severity": 2.0})
                sev.append(float(info.get("severity", 2.0)))
            max_sev = max(sev) if sev else 0.0
            num_legs = max(0, len(route_list) - 1)
            score = max_sev * 1.0 + num_legs * 0.5
            return float(score)
        except Exception:
            return float(9999.0)

    for r in routes:
        r["score"] = compute_score(r["route_list"])

    # ----- 4. Sort routes by score and return top_k -----
    routes_sorted = sorted(routes, key=lambda x: x["score"])[:top_k]

    # keep only needed keys
    cleaned = []
    for r in routes_sorted:
        cleaned.append({
            "flight_id": r.get("flight_id"),
            "route_id": r.get("route_id"),
            "route_sequence": r.get("route_sequence"),
            "score": r.get("score"),
        })

    return cleaned


# --- Spark REST API helpers -------------------------------------------------
from typing import Optional


def _fetch_json(url: str, timeout: int = 5):
    """Helper to GET JSON from URL and return python object. Raises on HTTP error."""
    resp = requests.get(url, timeout=timeout)
    resp.raise_for_status()
    return resp.json()


def fetch_spark_app_id(ui_port: int = 4040) -> Optional[str]:
    """Return the first Spark application id visible on the local Spark UI.

    Example: 'local-1234567890'
    """
    url = f"http://localhost:{ui_port}/api/v1/applications"
    apps = _fetch_json(url)
    if not apps:
        return None
    return apps[0].get("id")


def fetch_jobs_rdd(sc: SparkContext, ui_port: int = 4040):
    """Fetch jobs JSON from Spark REST API and return as an RDD of dicts."""
    app_id = fetch_spark_app_id(ui_port=ui_port)
    if not app_id:
        return sc.emptyRDD()
    url = f"http://localhost:{ui_port}/api/v1/applications/{app_id}/jobs"
    jobs = _fetch_json(url)
    return sc.parallelize(jobs)


def fetch_stages_rdd(sc: SparkContext, ui_port: int = 4040):
    """Fetch stages JSON from Spark REST API and return as an RDD of dicts."""
    app_id = fetch_spark_app_id(ui_port=ui_port)
    if not app_id:
        return sc.emptyRDD()
    url = f"http://localhost:{ui_port}/api/v1/applications/{app_id}/stages"
    stages = _fetch_json(url)
    return sc.parallelize(stages)


def fetch_tasks_for_stage_rdd(sc: SparkContext, stage_id: int, ui_port: int = 4040):
    """Fetch task list for a single stage and return as an RDD of dicts.

    Tries common REST endpoints for tasks and returns an empty RDD if none work.
    """
    app_id = fetch_spark_app_id(ui_port=ui_port)
    if not app_id:
        return sc.emptyRDD()

    candidates = [
        f"http://localhost:{ui_port}/api/v1/applications/{app_id}/stages/{stage_id}/taskList",
        f"http://localhost:{ui_port}/api/v1/applications/{app_id}/stages/{stage_id}/tasks",
    ]

    for url in candidates:
        try:
            tasks = _fetch_json(url)
            return sc.parallelize(tasks)
        except Exception:
            continue

    return sc.emptyRDD()


def fetch_all_tasks_rdd(sc: SparkContext, ui_port: int = 4040):
    """Fetch tasks for all stages and return a single RDD of task dicts."""
    stages_rdd = fetch_stages_rdd(sc, ui_port=ui_port)
    if stages_rdd.isEmpty():
        return sc.emptyRDD()
    stages = stages_rdd.collect()
    all_tasks = []
    for s in stages:
        sid = s.get("stageId") or s.get("id")
        if sid is None:
            continue
        trdd = fetch_tasks_for_stage_rdd(sc, sid, ui_port=ui_port)
        if trdd.isEmpty():
            continue
        all_tasks.extend(trdd.collect())

    return sc.parallelize(all_tasks)


def example_filter_active_tasks_rdd(tasks_rdd):
    """Return tasks that appear active/running.

    Adapt the predicate to your Spark version (task 'status' values vary).
    """
    return tasks_rdd.filter(lambda t: t.get("status", "").upper() == "RUNNING")

if __name__ == "__main__":
    # simple local test
    sc = create_spark()
    res = score_routes("DEL", "BOM", top_k=5)
    print(json.dumps(res, indent=2))
    # SparkContext will stop when process exits
