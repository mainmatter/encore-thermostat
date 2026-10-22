#!/usr/bin/env python3
"""Exercise the Encore app through its local service proxy."""
import json
import os
from pathlib import Path
import time
import tomllib
import urllib.request
import uuid

ROOT = Path(__file__).resolve().parents[1]

def request(url, token, method="GET", data=None):
    payload = None if data is None else json.dumps(data).encode()
    headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
    with urllib.request.urlopen(urllib.request.Request(url, payload, headers, method=method), timeout=20) as response:
        body = response.read()
        return json.loads(body) if body else None

def main():
    tokens = tomllib.loads((ROOT / ".secrets.user.toml").read_text())["shared"]
    base = os.environ.get("HEARTH_URL", "http://localhost:4000").rstrip("/")
    devices, automations, archive = (base + "/" + name for name in ("devices", "automations", "archive"))
    reading = json.loads((ROOT / "tests/fixtures/thermostat.json").read_text())
    reading["event_id"] = str(uuid.uuid4())
    accepted = request(devices + "/telemetry", tokens["DevicesIngestToken"], "POST", reading)
    print("Accepted reading:", json.dumps(accepted, indent=2))
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        decisions = request(automations + "/decisions", tokens["HouseInternalToken"])
        matches = [item for item in decisions if item["event_id"] == reading["event_id"]]
        if matches:
            print("Heating decision:", json.dumps(matches[0], indent=2))
            break
        time.sleep(0.25)
    else:
        raise RuntimeError("Timed out waiting for the Encore subscription")
    snapshot = request(archive + "/snapshots", tokens["HouseInternalToken"], "POST")
    assert request(archive + "/snapshots/" + snapshot["id"], tokens["HouseInternalToken"]) == snapshot
    print("Stored and read back snapshot:", snapshot["id"])
    print("Metadata:", json.dumps(request(devices + "/meta", tokens["HouseInternalToken"]), indent=2))
    print("Inspect activity with encore-alpha logs, trace list, metrics list, and pubsub ls.")

if __name__ == "__main__":
    main()
