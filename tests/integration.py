#!/usr/bin/env python3
"""End-to-end Encore tests in a disposable checkout and infrastructure namespace.

No Docker or third-party Python packages. Requires Python 3.11+, Cargo, encore-alpha.
Each test starts three real services; no local development data or credentials are used.
"""
from concurrent.futures import ThreadPoolExecutor
import json
import os
import re
from pathlib import Path
import shutil
import socket
import subprocess
import tempfile
import time
import unittest
import urllib.error
import urllib.request
import uuid

ROOT = Path(__file__).resolve().parents[1]
ENCORE = os.environ.get("ENCORE", "encore-alpha")

class StackTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="hearth-encore-test-")
        self.addCleanup(self.temp.cleanup)
        self.cwd = Path(self.temp.name)
        for name in ("Cargo.toml", "Cargo.lock", "encore.app"):
            shutil.copy2(ROOT / name, self.cwd / name)
        for name in ("crates", "services"):
            shutil.copytree(ROOT / name, self.cwd / name)
        # A standalone app gets independent runtime infrastructure. Reuse compiled
        # dependencies, but never reuse the developer's databases or secret file.
        self.env = {**os.environ, "CARGO_TARGET_DIR": str(ROOT / "target"), "RUST_LOG": "info"}
        self.tokens = {name: uuid.uuid4().hex for name in ("DevicesIngestToken", "HouseInternalToken", "HouseEventSigningKey")}
        secret_file = self.cwd / ".secrets.user.toml"
        secret_file.write_text("[shared]\n" + "".join(f"{name} = {json.dumps(value)}\n" for name, value in self.tokens.items()))
        secret_file.chmod(0o600)
        (self.cwd / "services/devices/ingest.user.config.toml").write_text("requests_per_minute = 4\noutbox_poll_ms = 50\n")
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            port = listener.getsockname()[1]
        self.base = f"http://127.0.0.1:{port}"
        self.gateway = f"http://127.0.0.1:{port+1}"
        self.output = open(self.cwd / "run.log", "w+")
        self.addCleanup(self.output.close)
        self.process = subprocess.Popen([ENCORE, "run", "--ui", "plain", "--watch=false", "--port", str(port)], cwd=self.cwd, env=self.env, stdout=self.output, stderr=subprocess.STDOUT)
        self.addCleanup(self.stop)
        for service in ("devices", "automations", "archive"):
            self.eventually(lambda service=service: self.request(service, "/healthz", raw=True)[0] == 200, timeout=180)
        self.fixture = json.loads((ROOT / "tests/fixtures/thermostat.json").read_text())
        self.fixture["event_id"] = str(uuid.uuid4())

    def stop(self):
        subprocess.run([ENCORE, "stop"], cwd=self.cwd, env=self.env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=40)
        if self.process.poll() is None:
            self.process.terminate()
            try: self.process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                self.process.kill(); self.process.wait()

    def cli(self, *args):
        return subprocess.run([ENCORE, *args], cwd=self.cwd, env=self.env, check=True, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=60).stdout

    def request(self, service, path, method="GET", data=None, token=None, raw=False, extra_headers=None, gateway=False):
        if token is None:
            token = self.tokens["DevicesIngestToken" if path == "/telemetry" else "HouseInternalToken"]
        headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
        headers.update(extra_headers or {})
        payload = None if data is None else json.dumps(data).encode()
        url = self.gateway + path if gateway else self.base + "/" + service + path
        req = urllib.request.Request(url, payload, headers, method=method)
        try: response = urllib.request.urlopen(req, timeout=20)
        except urllib.error.HTTPError as error: response = error
        with response:
            body = response.read().decode()
            return response.status, body if raw else (json.loads(body) if body else None)

    def eventually(self, predicate, timeout=40):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                value = predicate()
                if value: return value
            except (urllib.error.URLError, ConnectionError, TimeoutError): pass
            time.sleep(0.25)
        self.output.flush()
        self.fail("Timed out waiting for Encore app\n" + getattr(self, "trace_spans", "") + "\n" + (self.cwd / "run.log").read_text()[-15000:])

    def test_pipeline_recovery_cron_and_trace(self):
        self.assertEqual(self.request("devices", "/readings")[1], [])
        self.assertEqual(self.request("devices", "/telemetry", "POST", self.fixture, token="wrong")[0], 401)
        self.assertEqual(self.request("devices", "/telemetry", "POST", {**self.fixture, "temperature_c": 100})[0], 400)
        self.cli("pubsub", "pause", "home.telemetry", "heating-rules")
        trace_id = uuid.uuid4().hex
        headers = {"traceparent": f"00-{trace_id}-00f067aa0ba902b7-01"}
        self.assertEqual(self.request("devices", "/telemetry", "POST", self.fixture, extra_headers=headers)[0], 201)
        self.assertEqual(self.request("devices", "/telemetry", "POST", self.fixture)[0], 200)
        self.assertEqual(self.request("devices", "/telemetry", "POST", {**self.fixture, "temperature_c": 22.0})[0], 409)
        self.assertEqual(self.request("devices", "/telemetry", "POST", self.fixture)[0], 200)
        self.assertEqual(self.request("devices", "/telemetry", "POST", self.fixture)[0], 429)
        warm = {**self.fixture, "event_id": str(uuid.uuid4()), "device_id": "thermostat-next", "temperature_c": 23.0}
        self.assertEqual(self.request("devices", "/telemetry", "POST", warm)[0], 201)
        self.assertEqual(self.request("automations", "/decisions")[1], [])
        self.cli("pubsub", "resume", "home.telemetry", "heating-rules")
        def both_decisions():
            decisions = self.request("automations", "/decisions")[1]
            return decisions if len(decisions) == 2 else None
        decisions = self.eventually(both_decisions)
        self.assertEqual([item["action"] for item in sorted(decisions, key=lambda item: item["sequence"])], ["heat", "idle"])
        self.assertIn("idle", self.cli("db", "query", "--database", "automations", "SELECT action FROM room_state WHERE room='living-room'"))
        self.cli("db", "query", "--database", "devices", "UPDATE outbox SET published_at=NULL")
        def replay_handled():
            metric = self.cli("metrics", "get", "automations.home_events_deduplicated_total", "--points")
            return any(float(value) >= 2 for value in re.findall(r"^\s+\d{2}:\d{2}:\d{2}\.\d+\s+([0-9.]+)", metric, re.M))
        self.eventually(replay_handled)
        self.assertEqual(len(self.request("automations", "/decisions")[1]), 2)
        status, snapshot = self.request("archive", "/snapshots", "POST")
        self.assertEqual(status, 201)
        self.assertIn(self.fixture["event_id"], [reading["event_id"] for reading in snapshot["readings"]])
        self.assertEqual(self.request("archive", "/snapshots/" + snapshot["id"])[1], snapshot)
        self.assertEqual(self.request("archive", "/snapshots/" + snapshot["id"], "DELETE")[0], 204)
        self.assertEqual(self.request("archive", "/snapshots/" + snapshot["id"])[0], 404)
        # Development has no cron scheduler: invoke the actual private callback.
        first = self.request("archive", "/internal/cron/snapshot", "POST")[1]
        second = self.request("archive", "/internal/cron/snapshot", "POST")[1]
        self.assertEqual(first, second)
        self.assertEqual(self.request("archive", "/internal/jobs/snapshot", "POST", token="wrong")[0], 401)
        # The public gateway must not expose the unauthenticated private callback.
        self.assertEqual(self.request("archive", "/internal/cron/snapshot", "POST", raw=True, gateway=True)[0], 404)
        meta = self.request("devices", "/meta")[1]
        self.assertEqual(meta["service"], "devices")
        def trace_arrived():
            trace = self.cli("trace", "get", trace_id)
            self.trace_spans = "\n".join(line for line in trace.splitlines() if re.match(r"^\s*(devices|automations|encore-proxy) ", line))
            return all(name in trace for name in ("devices.accept_reading", "devices.publish_outbox", "publish home.telemetry"))
        self.eventually(trace_arrived)
        def delivery_arrived():
            traces = self.cli("trace", "list", "--limit", "500")
            for line in traces.splitlines():
                if "process heating-rules" in line:
                    delivery = self.cli("trace", "get", line.split()[0])
                    if trace_id in delivery and "automations.evaluate_rule" in delivery:
                        return True
            return False
        self.eventually(delivery_arrived)
        logs = self.cli("logs", "--json", "--all")
        self.assertIn("telemetry accepted", logs)
        for token in self.tokens.values(): self.assertNotIn(token, logs)

    def scalar(self, query):
        text = self.cli("db", "query", "--database", "devices", query)
        values = re.findall(r"^\s*(\d+)\s*$", text, re.M)
        self.assertEqual(len(values), 1, text)
        return int(values[0])

    def test_sigterm_drains_an_inflight_ingest(self):
        status = json.loads(self.cli("status", "--json"))
        port = next(service["port"] for service in status["services"] if service["name"] == "devices")
        holder = subprocess.Popen([ENCORE, "db", "query", "--database", "devices", "SELECT pg_advisory_lock(1001), pg_sleep(3)"],
            cwd=self.cwd, env=self.env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        self.addCleanup(lambda: holder.wait(timeout=15))
        self.eventually(lambda: self.scalar("SELECT count(*) FROM pg_locks WHERE locktype='advisory' AND objid=1001 AND granted") == 1)
        req = urllib.request.Request(f"http://127.0.0.1:{port}/telemetry", json.dumps(self.fixture).encode(),
            {"content-type": "application/json", "authorization": "Bearer " + self.tokens["DevicesIngestToken"]}, method="POST")
        def ingest():
            with urllib.request.urlopen(req, timeout=15) as response:
                return response.status, json.load(response)
        with ThreadPoolExecutor(max_workers=1) as executor:
            response = executor.submit(ingest)
            self.eventually(lambda: self.scalar("SELECT count(*) FROM pg_locks WHERE locktype='advisory' AND objid=1001 AND NOT granted") == 1)
            self.cli("stop")
            code, reading = response.result(timeout=15)
            self.assertEqual(code, 201)
            self.assertEqual(reading["event_id"], self.fixture["event_id"])
        self.assertEqual(holder.wait(timeout=15), 0)
        self.assertEqual(self.scalar("SELECT count(*) FROM readings"), 1)

if __name__ == "__main__":
    unittest.main(verbosity=2)
