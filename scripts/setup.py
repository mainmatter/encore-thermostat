#!/usr/bin/env python3
"""Generate local credentials once. Existing .env files are never overwritten."""
import os
from pathlib import Path
import secrets

ROOT = Path(__file__).resolve().parents[1]
SECRET_NAMES = (
    "POSTGRES_PASSWORD", "DEVICES_DB_PASSWORD", "AUTOMATIONS_DB_PASSWORD",
    "REDIS_PASSWORD", "NATS_PASSWORD", "ARCHIVE_S3_ACCESS_KEY",
    "ARCHIVE_S3_SECRET_KEY", "DEVICES_INGEST_TOKEN", "HOUSE_EVENT_SIGNING_KEY",
    "HOUSE_INTERNAL_TOKEN",
)

def credentials():
    return {name: secrets.token_hex(24) for name in SECRET_NAMES}

def main():
    path = ROOT / ".env"
    try:
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    except FileExistsError:
        print(".env already exists; keeping its values.")
        return
    with os.fdopen(fd, "w") as output:
        output.write("# Generated local-only credentials; keep this file out of version control.\n")
        for name, value in credentials().items():
            output.write(f"{name}={value}\n")
    print("Created .env. Run: docker compose --profile observability up --build --wait")

if __name__ == "__main__":
    main()
