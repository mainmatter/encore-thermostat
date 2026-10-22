#!/usr/bin/env python3
"""Create local Encore credentials without overwriting existing values."""
import json
import os
from pathlib import Path
import secrets
import tomllib

ROOT = Path(__file__).resolve().parents[1]
SECRET_NAMES = (
    "DevicesIngestToken",
    "HouseEventSigningKey",
    "HouseInternalToken",
)

def main():
    path = ROOT / ".secrets.user.toml"
    legacy_path = ROOT / ".secrets.local.toml"
    existing = tomllib.loads(legacy_path.read_text()).get("shared", {}) if legacy_path.exists() else {}
    try:
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    except FileExistsError:
        print("Keeping existing .secrets.user.toml.")
        return
    with os.fdopen(fd, "w") as output:
        output.write("# Local Encore overrides; never commit this file.\n[shared]\n")
        for name in SECRET_NAMES:
            value = existing[name] if name in existing else secrets.token_hex(24)
            output.write(f"{name} = {json.dumps(value)}\n")
    print("Created local Encore secrets.")

if __name__ == "__main__":
    main()
