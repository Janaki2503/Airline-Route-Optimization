"""
Simple CLI monitor that uses the Flask proxy endpoints or direct REST API
to print a quick summary of Spark applications, executors, jobs and stages.

Usage: python monitor_spark.py
"""
import sys
import requests

BASE = "http://localhost:5000/api/spark"


def fetch(path):
    try:
        r = requests.get(f"{BASE}{path}", timeout=3)
        r.raise_for_status()
        return r.json()
    except Exception as e:
        print(f"Failed to fetch {path}: {e}")
        return None


def main():
    apps = fetch('/applications')
    if not apps:
        print("No applications found")
        return

    for a in apps:
        app_id = a.get('id') or a.get('appId') or a.get('applicationId')
        name = a.get('name') or '<unknown>'
        print(f"Application: {name} ({app_id})")
        ex = fetch(f"/applications/{app_id}/executors")
        if ex:
            print("  Executors:")
            for e in ex:
                print(f"    - {e.get('id') or e.get('executorId')} host={e.get('hostPort')}")
        jobs = fetch(f"/applications/{app_id}/jobs")
        if jobs:
            print(f"  Jobs: {len(jobs)}")
            for j in jobs[:5]:
                print(f"    - job={j.get('jobId') or j.get('id')} status={j.get('status')}")
        stages = fetch(f"/applications/{app_id}/stages")
        if stages:
            print(f"  Stages: {len(stages)}")
            for s in stages[:5]:
                print(f"    - stage={s.get('stageId') or s.get('id')} name={s.get('name')}")
        print('')


if __name__ == '__main__':
    main()
