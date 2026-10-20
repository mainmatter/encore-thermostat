#!/usr/bin/env python3
"""Real infrastructure per test: unique Compose project, volumes, ports, secrets.

Run from any directory: python3 tests/integration.py
Only Python's standard library and a working Docker Compose v2 are required.
"""
from concurrent.futures import ThreadPoolExecutor
import json
import os
import shlex
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
import urllib.error
import urllib.request
import uuid

ROOT = Path(__file__).resolve().parents[1]
COMPOSE = shlex.split(os.environ.get("COMPOSE_COMMAND", "docker compose"))
sys.path.insert(0, str(ROOT / "scripts"))
from setup import credentials  # noqa: E402


def environment():
    return {
        **os.environ, **credentials(), "BUILD_REVISION": "integration",
        "APP_ENV": "test", "DEPLOYMENT_ID": "isolated-test",
        "OTEL_EXPORTER_OTLP_ENDPOINT": "",
        **{f"{name}_PORT": "0" for name in ("DEVICES", "AUTOMATIONS", "ARCHIVE", "SCHEDULER", "STORAGE_CONSOLE", "JAEGER", "PROMETHEUS")},
    }


class StackTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        subprocess.run(["docker", "info"], check=True, stdout=subprocess.DEVNULL)
        # All four binaries share one image; subsequent test projects reuse it.
        subprocess.run(COMPOSE + ["--env-file", os.devnull, "build", "devices"], cwd=ROOT, env=environment(), check=True)

    def compose(self, *args, check=True):
        return subprocess.run(self.command + list(args), cwd=ROOT, env=self.env, check=check, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)

    def setUp(self):
        self.env = environment()
        tracing_test = self._testMethodName == "test_traces_and_structured_logs"
        if tracing_test:
            self.env["OTEL_EXPORTER_OTLP_ENDPOINT"] = "http://jaeger:4318"
        self.project = "hearth-test-" + uuid.uuid4().hex[:12]
        # Keep bind-mounted config under the checkout: desktop Docker engines
        # commonly share the home directory but not the OS temporary directory.
        fixture_root = ROOT / "target" / "integration-fixtures"
        fixture_root.mkdir(parents=True, exist_ok=True)
        self.temp = tempfile.TemporaryDirectory(prefix="hearth-fixture-", dir=fixture_root)
        self.addCleanup(self.temp.cleanup)
        config = Path(self.temp.name) / "cron.toml"
        config.write_text('snapshot_schedule = "*/2 * * * * *"\n')
        devices_config = Path(self.temp.name) / "devices.toml"
        devices_config.write_text("requests_per_minute = 4\ncache_ttl_seconds = 300\noutbox_poll_ms = 50\n")
        override = Path(self.temp.name) / "compose.yaml"
        override.write_text(
            "services:\n  scheduler:\n    environment:\n      SCHEDULER_CONFIG_FILE: /test-config.toml\n    volumes:\n      - " + json.dumps(f"{config}:/test-config.toml:ro") + "\n"
            "  devices:\n    environment:\n      DEVICES_CONFIG_FILE: /test-devices.toml\n    volumes:\n      - " + json.dumps(f"{devices_config}:/test-devices.toml:ro") + "\n"
        )
        self.command = COMPOSE + ["--env-file", os.devnull, "-p", self.project, "-f", str(ROOT / "compose.yaml"), "-f", str(override)]
        if tracing_test:
            self.command += ["--profile", "observability"]
        self.addCleanup(lambda: self.compose("down", "--volumes", "--remove-orphans", check=False))
        services = ["devices", "automations", "archive"] + (["jaeger", "prometheus"] if tracing_test else [])
        started = self.compose("up", "-d", "--wait", "--wait-timeout", "120", *services, check=False)
        if started.returncode:
            self.fail(started.stdout + "\n" + self.compose("logs", "--no-color", check=False).stdout)
        self.urls = {name: "http://" + self.compose("port", name, str(port)).stdout.strip() for name, port in (("devices", 3001), ("automations", 3002), ("archive", 3003))}
        for url in self.urls.values():
            def reachable():
                try:
                    with urllib.request.urlopen(url + "/healthz", timeout=2) as response:
                        return response.status == 200
                except OSError:
                    return False
            self.eventually(reachable)
        self.fixture = json.loads((ROOT / "tests/fixtures/thermostat.json").read_text())
        self.fixture["event_id"] = str(uuid.uuid4())

    def request(self, service, path, method="GET", data=None, token=None, raw=False, extra_headers=None):
        if token is None:
            token = self.env["DEVICES_INGEST_TOKEN" if path == "/telemetry" else "HOUSE_INTERNAL_TOKEN"]
        headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
        headers.update(extra_headers or {})
        payload = None if data is None else json.dumps(data).encode()
        req = urllib.request.Request(self.urls[service] + path, payload, headers, method=method)
        try:
            response = urllib.request.urlopen(req, timeout=20)
        except urllib.error.HTTPError as error:
            response = error
        with response:
            body = response.read().decode()
            return response.status, body if raw else (json.loads(body) if body else None)

    def eventually(self, predicate, timeout=30):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                result = predicate()
            except (urllib.error.URLError, ConnectionError):
                # Desktop port forwarding may briefly lag behind container health.
                result = False
            if result:
                return result
            time.sleep(0.2)
        self.fail("Timed out waiting for asynchronous work\n" + self.compose("logs", "--no-color", "--tail", "30", check=False).stdout)

    def sql(self, database, query):
        return self.compose("exec", "-T", "postgres", "psql", "-U", "postgres", "-d", database, "-At", "-c", query).stdout.strip()

    def test_pipeline_storage_auth_and_scheduled_request(self):
        self.assertEqual(self.request("devices", "/readings")[1], [])
        self.assertEqual(self.request("devices", "/telemetry", "POST", self.fixture, token="wrong")[0], 401)
        invalid = {**self.fixture, "temperature_c": 100}
        self.assertEqual(self.request("devices", "/telemetry", "POST", invalid)[0], 400)
        self.assertEqual(self.request("devices", "/telemetry", "POST", self.fixture)[0], 201)
        self.assertEqual(self.request("devices", "/telemetry", "POST", self.fixture)[0], 200)
        self.assertEqual(self.request("devices", "/telemetry", "POST", {**self.fixture, "temperature_c": 22.0})[0], 409)
        self.assertEqual(self.request("devices", "/telemetry", "POST", self.fixture)[0], 200)
        self.assertEqual(self.request("devices", "/telemetry", "POST", self.fixture)[0], 429)
        decisions = self.eventually(lambda: self.request("automations", "/decisions")[1])
        self.assertEqual(len(decisions), 1)
        self.assertEqual(decisions[0]["action"], "heat")
        self.assertEqual(self.sql("devices", "SELECT count(*) FROM readings"), "1")
        # Inspect the actual Redis transaction result and Lua expiry, not a mock.
        redis = ("exec", "-T", "redis", "sh", "-c")
        cache = self.eventually(lambda: self.compose(*redis, 'REDISCLI_AUTH="$REDIS_PASSWORD" redis-cli --raw GET latest:thermostat-living-room').stdout.strip())
        self.assertEqual(json.loads(cache)["event_id"], self.fixture["event_id"])
        ttl = self.compose(*redis, 'REDISCLI_AUTH="$REDIS_PASSWORD" redis-cli --raw TTL ingest:thermostat-living-room').stdout.strip()
        self.assertGreater(int(ttl), 0)
        status, snapshot = self.request("archive", "/snapshots", "POST")
        self.assertEqual(status, 201)
        self.assertEqual(snapshot["readings"][0]["event_id"], self.fixture["event_id"])
        self.assertEqual(self.request("archive", f"/snapshots/{snapshot['id']}")[1], snapshot)
        self.assertEqual(len(self.request("archive", "/snapshots")[1]), 1)
        self.assertEqual(self.request("archive", f"/snapshots/{snapshot['id']}", "DELETE")[0], 204)
        self.assertEqual(self.request("archive", f"/snapshots/{snapshot['id']}")[0], 404)
        meta = self.request("devices", "/meta")[1]
        self.assertEqual(meta["environment"], "test")
        self.assertEqual(meta["deployment"], "isolated-test")
        metrics = self.request("devices", "/metrics", raw=True)[1]
        for metric in ("home_readings_accepted_total", "home_requests_in_flight", "home_http_request_duration_seconds_bucket"):
            self.assertIn(metric, metrics)
        self.compose("up", "-d", "--wait", "scheduler")
        self.eventually(lambda: self.request("archive", "/snapshots")[1], timeout=12)

    def test_subscriber_recovery_ordering_and_replayed_outbox(self):
        self.compose("stop", "automations")
        first = self.request("devices", "/telemetry", "POST", self.fixture)[1]
        warm = {**self.fixture, "event_id": str(uuid.uuid4()), "temperature_c": 23.0}
        second = self.request("devices", "/telemetry", "POST", warm)[1]
        self.assertLess(first["sequence"], second["sequence"])
        self.compose("up", "-d", "--wait", "automations")
        self.urls["automations"] = "http://" + self.compose("port", "automations", "3002").stdout.strip()
        self.eventually(lambda: len(self.request("automations", "/decisions")[1]) == 2)
        decisions = sorted(self.request("automations", "/decisions")[1], key=lambda item: item["sequence"])
        self.assertEqual([item["action"] for item in decisions], ["heat", "idle"])
        self.assertEqual(self.sql("automations", "SELECT action FROM room_state WHERE room='living-room'"), "idle")
        self.sql("devices", "UPDATE outbox SET published_at=NULL")
        self.eventually(lambda: self.sql("devices", "SELECT count(*) FROM outbox WHERE published_at IS NULL") == "0")
        # Wait for both replays to be acknowledged by inspecting broker consumer state.
        self.eventually(lambda: "home_events_deduplicated_total 2" in self.request("automations", "/metrics", raw=True)[1])
        self.assertEqual(len(self.request("automations", "/decisions")[1]), 2)
        self.assertEqual(self.sql("automations", "SELECT action FROM room_state WHERE room='living-room'"), "idle")

    def test_sigterm_drains_an_inflight_request(self):
        # Hold the same ingest lock used by the service so the HTTP request is
        # certainly in flight when SIGTERM arrives. No timing-only assertion.
        holder = subprocess.Popen(self.command + ["exec", "-T", "postgres", "psql", "-U", "postgres", "-d", "devices", "-c", "SELECT pg_advisory_lock(1001); SELECT pg_sleep(4)"], cwd=ROOT, env=self.env, stdout=subprocess.DEVNULL)
        self.addCleanup(lambda: holder.wait(timeout=10))
        self.eventually(lambda: int(self.sql("devices", "SELECT count(*) FROM pg_locks WHERE locktype='advisory' AND objid=1001 AND granted")) == 1)
        with ThreadPoolExecutor(max_workers=1) as executor:
            response = executor.submit(self.request, "devices", "/telemetry", "POST", self.fixture)
            self.eventually(lambda: int(self.sql("devices", "SELECT count(*) FROM pg_locks WHERE locktype='advisory' AND objid=1001 AND NOT granted")) == 1)
            self.compose("stop", "devices")
            self.assertEqual(response.result()[0], 201)
        holder.wait(timeout=10)
        self.assertEqual(self.compose("ps", "-a", "--format", "{{.ExitCode}}", "devices").stdout.strip(), "0")
        self.compose("up", "-d", "--wait", "devices")
        self.urls["devices"] = "http://" + self.compose("port", "devices", "3001").stdout.strip()
        self.eventually(lambda: len(self.request("automations", "/decisions")[1]) == 1)

    def test_traces_and_structured_logs(self):
        trace_id = "4bf92f3577b34da6a3ce929d0e0e4736"
        headers = {"traceparent": f"00-{trace_id}-00f067aa0ba902b7-01"}
        self.assertEqual(self.request("devices", "/telemetry", "POST", self.fixture, extra_headers=headers)[0], 201)
        self.eventually(lambda: len(self.request("automations", "/decisions")[1]) == 1)
        jaeger = "http://" + self.compose("port", "jaeger", "16686").stdout.strip()
        def trace_arrived():
            try:
                with urllib.request.urlopen(f"{jaeger}/api/traces/{trace_id}", timeout=5) as response:
                    traces = json.load(response)["data"]
                spans = {span["operationName"] for trace in traces for span in trace["spans"]}
                return {"devices.accept_reading", "devices.publish_outbox", "automations.evaluate_rule"} <= spans
            except urllib.error.HTTPError as error:
                error.close()
                return False
        self.eventually(trace_arrived)
        logs = self.compose("logs", "--no-color", "--no-log-prefix", "devices").stdout
        records = [json.loads(line) for line in logs.splitlines() if line.startswith("{")]
        record = next(item for item in records if item.get("message") == "telemetry accepted")
        self.assertEqual(record["trace_id"], trace_id)
        self.assertIsInstance(record["fields"]["sequence"], int)
        for name in ("HOUSE_EVENT_SIGNING_KEY", "DEVICES_INGEST_TOKEN", "HOUSE_INTERNAL_TOKEN"):
            self.assertNotIn(self.env[name], logs)


if __name__ == "__main__":
    unittest.main(verbosity=2)
