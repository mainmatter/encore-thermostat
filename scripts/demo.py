#!/usr/bin/env python3
"""Exercise the running stack without third-party Python packages."""
import json
import os
from pathlib import Path
import time
import urllib.request
import uuid

ROOT = Path(__file__).resolve().parents[1]

def read_env(path):
    return dict(line.split("=", 1) for line in path.read_text().splitlines() if line and not line.startswith("#"))

def request(url, token, method="GET", data=None):
    payload = None if data is None else json.dumps(data).encode()
    headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
    with urllib.request.urlopen(urllib.request.Request(url, payload, headers, method=method), timeout=20) as response:
        body = response.read()
        return json.loads(body) if body else None

def main():
    env = {**read_env(ROOT / ".env"), **os.environ}
    devices = f"http://localhost:{env.get('DEVICES_PORT', '3001')}"
    automations = f"http://localhost:{env.get('AUTOMATIONS_PORT', '3002')}"
    archive = f"http://localhost:{env.get('ARCHIVE_PORT', '3003')}"
    reading = json.loads((ROOT / "tests/fixtures/thermostat.json").read_text())
    reading["event_id"] = str(uuid.uuid4())
    accepted = request(f"{devices}/telemetry", env["DEVICES_INGEST_TOKEN"], "POST", reading)
    print("Accepted reading:", json.dumps(accepted, indent=2))
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        decisions = request(f"{automations}/decisions", env["HOUSE_INTERNAL_TOKEN"])
        matches = [item for item in decisions if item["event_id"] == reading["event_id"]]
        if matches:
            print("Heating decision:", json.dumps(matches[0], indent=2))
            break
        time.sleep(0.25)
    else:
        raise RuntimeError("Timed out waiting for the automation subscriber")
    snapshot = request(f"{archive}/snapshots", env["HOUSE_INTERNAL_TOKEN"], "POST")
    restored = request(f"{archive}/snapshots/{snapshot['id']}", env["HOUSE_INTERNAL_TOKEN"])
    assert restored == snapshot
    print("Stored and read back snapshot:", snapshot["id"])
    print("Metadata:", json.dumps(request(f"{devices}/meta", env["HOUSE_INTERNAL_TOKEN"]), indent=2))
    print(f"Metrics: http://localhost:{env.get('PROMETHEUS_PORT', '9090')} | Traces: http://localhost:{env.get('JAEGER_PORT', '16686')}")

if __name__ == "__main__":
    main()
