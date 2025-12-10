# app.py
import os
import logging
import requests
from flask import Flask, request, jsonify, render_template, Response, stream_with_context
from spark_job import create_spark, score_routes, load_airport_meta

app = Flask(__name__, static_folder="static", template_folder="templates")

# Simple logging for proxied requests
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Config
SPARK_UI_BASE = os.getenv("SPARK_UI_BASE", "http://localhost:4040")
WEATHER_API_KEY = os.getenv("WEATHER_API_KEY", "")

# Start SparkContext once (for Spark UI) – we don't actually use it in scoring
sc = create_spark(ui_port=int(os.getenv("SPARK_UI_PORT", "4040")))
# If Spark moved the UI to a different available port, detect the actual UI URL
try:
    # SparkContext exposes the UI url as sc.uiWebUrl in many Spark versions
    ui_url = getattr(sc, 'uiWebUrl', None)
    if ui_url:
        # Normalize the detected UI URL. If Spark reports a hostname that may not
        # be resolvable (for example the machine name 'jaanu'), prefer using
        # the loopback address with the same port so the Flask proxy can reach it.
        from urllib.parse import urlparse
        import socket

        parsed = urlparse(ui_url)
        host = parsed.hostname
        port = parsed.port or (443 if parsed.scheme == 'https' else 80)

        try:
            # Attempt to resolve the reported hostname
            ip = socket.gethostbyname(host) if host else None
        except Exception:
            ip = None

        if host in (None, 'localhost', '127.0.0.1') or (ip and ip.startswith('127.')):
            SPARK_UI_BASE = ui_url.rstrip('/')
        else:
            # If the reported host is not loopback and resolution failed or points
            # to a non-loopback address the Flask server may not be able to reach
            # it under that name from the local machine/browser. Fall back to
            # loopback with detected port which should work for local deployments.
            SPARK_UI_BASE = f"http://127.0.0.1:{port}"

        logger.info("Detected Spark UI at %s (using %s)", ui_url, SPARK_UI_BASE)
    else:
        logger.info("Spark UI base remains %s (sc.uiWebUrl not found)", SPARK_UI_BASE)
except Exception:
    logger.exception("Unable to detect Spark UI URL; using %s", SPARK_UI_BASE)


def find_spark_ui_base(timeout=1, ports=range(4040, 4051)):
    """Best-effort discovery of a reachable local Spark UI base URL.

    Tries the configured `SPARK_UI_BASE` first, then probes common ports
    (4040-4050) on localhost to find one that responds to the
    `/api/v1/applications` REST endpoint.
    """
    # try configured base first
    try:
        r = requests.get(f"{SPARK_UI_BASE.rstrip('/')}/api/v1/applications", timeout=timeout)
        if r.ok:
            return SPARK_UI_BASE.rstrip('/')
    except Exception:
        pass

    # probe common ports
    for p in ports:
        url = f"http://127.0.0.1:{p}"
        try:
            r = requests.get(f"{url}/api/v1/applications", timeout=timeout)
            if r.ok:
                logger.info("Discovered Spark UI at %s", url)
                return url
        except Exception:
            continue

    # fallback to configured value
    return SPARK_UI_BASE.rstrip('/')

@app.route("/")
def index():
    airports = ["DEL", "BOM", "BLR", "MAA", "HYD", "CCU", "AMD", "GOI", "COK", "PNQ"]
    try:
        airport_meta = load_airport_meta()
    except Exception:
        airport_meta = {}
    return render_template("index.html", airports=airports, airports_meta=airport_meta)

@app.route("/optimize", methods=["POST"])
def optimize():
    data = request.get_json() or request.form
    source = data.get("source")
    dest = data.get("destination")

    if not source or not dest:
        return jsonify({"error": "missing source/destination"}), 400

    try:
        # Now score_routes does not need Spark/SQLContext argument
        results = score_routes(source, dest, top_k=5)
        return jsonify({"status": "ok", "routes": results})
    except Exception as e:
        return jsonify({"error": str(e)}), 500


# --- Spark REST JSON proxy endpoints ---------------------------------------
@app.route("/api/spark/applications")
def api_spark_applications():
    """Return the list of applications from the local Spark UI REST API."""
    try:
        base = find_spark_ui_base()
        r = requests.get(f"{base}/api/v1/applications", timeout=3)
        r.raise_for_status()
        return jsonify(r.json())
    except Exception as e:
        logger.exception("Failed to fetch Spark applications")
        return jsonify({"error": str(e)}), 502


@app.route("/api/spark/applications/<app_id>/jobs")
def api_spark_jobs(app_id):
    try:
        base = find_spark_ui_base()
        r = requests.get(f"{base}/api/v1/applications/{app_id}/jobs", timeout=3)
        r.raise_for_status()
        return jsonify(r.json())
    except Exception as e:
        logger.exception("Failed to fetch Spark jobs for %s", app_id)
        return jsonify({"error": str(e)}), 502


@app.route("/api/spark/applications/<app_id>/stages")
def api_spark_stages(app_id):
    try:
        base = find_spark_ui_base()
        r = requests.get(f"{base}/api/v1/applications/{app_id}/stages", timeout=3)
        r.raise_for_status()
        return jsonify(r.json())
    except Exception as e:
        logger.exception("Failed to fetch Spark stages for %s", app_id)
        return jsonify({"error": str(e)}), 502


@app.route("/api/spark/applications/<app_id>/executors")
def api_spark_executors(app_id):
    try:
        base = find_spark_ui_base()
        r = requests.get(f"{base}/api/v1/applications/{app_id}/executors", timeout=3)
        r.raise_for_status()
        return jsonify(r.json())
    except Exception as e:
        logger.exception("Failed to fetch Spark executors for %s", app_id)
        return jsonify({"error": str(e)}), 502


@app.route("/api/spark/applications/<app_id>/storage")
def api_spark_storage(app_id):
    try:
        base = find_spark_ui_base()
        r = requests.get(f"{base}/api/v1/applications/{app_id}/storage/rdd", timeout=3)
        r.raise_for_status()
        return jsonify(r.json())
    except Exception as e:
        logger.exception("Failed to fetch Spark storage for %s", app_id)
        return jsonify({"error": str(e)}), 502


# Simple proxy to Spark UI (dev only)
@app.route("/spark-ui/<path:path>", methods=["GET"])
def proxy_spark_ui(path):
    base = find_spark_ui_base()
    target = f"{base}/{path}"
    logger.info("Proxying /spark-ui/%s -> %s", path, target)
    try:
        r = requests.get(target, stream=True)
    except Exception as e:
        logger.exception("Error fetching target %s", target)
        return Response(f"Upstream request failed: {e}", status=502)

    content_type = r.headers.get("Content-Type", "")

    # If the response is HTML, rewrite absolute asset paths so they go through our /spark-ui/ prefix.
    if content_type.startswith("text/html"):
        text = r.text
        # Rewrite absolute href/src attributes that start with '/' so they go through our /spark-ui/ prefix.
        # This covers links such as '/stages', '/environment', '/executors', '/static/..' etc.
        import re

        def repl(match):
            attr = match.group(1)
            quote = match.group(2)
            path = match.group(3)
            # don't rewrite full URLs (http:// or https://)
            if path.startswith('http://') or path.startswith('https://'):
                return f'{attr}={quote}/{path}{quote}'
            # prepend spark-ui prefix
            return f'{attr}={quote}/spark-ui/{path}{quote}'

        # pattern matches href or src, then =, then quote, then a path starting without additional leading slash removed
        # We capture the path after the leading slash
        text = re.sub(r'(href|src)=("|\')/([^"\']*)("|\')', repl, text)

        headers = {"Content-Type": content_type}
        logger.info("Proxied HTML %s -> %s (status=%s)", path, target, r.status_code)
        return Response(text, headers=headers, status=r.status_code)

    # For JavaScript responses, rewrite common absolute API/static paths so XHR/fetch calls go through our prefix.
    ct = content_type.lower()
    if "javascript" in ct or ct.startswith("text/") and "javascript" in ct:
        try:
            text = r.text
            # Common rewrites used by Spark UI JS
            text = text.replace('/api/', '/spark-ui/api/')
            text = text.replace('/static/', '/spark-ui/static/')
            text = text.replace('/jobs/', '/spark-ui/jobs/')
            text = text.replace('/stages/', '/spark-ui/stages/')
            text = text.replace('/storage/', '/spark-ui/storage/')
            text = text.replace('/environment/', '/spark-ui/environment/')
            text = text.replace('/executors/', '/spark-ui/executors/')
            headers = {"Content-Type": r.headers.get("Content-Type", "application/javascript")}
            logger.info("Proxied JS %s -> %s (status=%s)", path, target, r.status_code)
            return Response(text, headers=headers, status=r.status_code)
        except Exception:
            pass

    # For other non-HTML assets (images, CSS as bytes), stream the raw bytes through
    headers = {k: v for k, v in r.headers.items() if k.lower() in ("content-type", "content-length")}
    logger.info("Streaming asset %s -> %s (status=%s, content-type=%s)", path, target, r.status_code, content_type)
    return Response(stream_with_context(r.iter_content(chunk_size=1024)), headers=headers, status=r.status_code)

@app.route("/spark-ui/")
def proxy_root():
    return proxy_spark_ui("")

if __name__ == "__main__":
    port = int(os.getenv("FLASK_PORT", 5000))
    app.run(host="0.0.0.0", port=port, debug=False)
