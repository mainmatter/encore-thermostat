#!/bin/sh
set -eu
psql --username "$POSTGRES_USER" --dbname postgres --set ON_ERROR_STOP=1 \
  --set devices_password="$DEVICES_DB_PASSWORD" \
  --set automations_password="$AUTOMATIONS_DB_PASSWORD" <<'SQL'
CREATE USER devices WITH PASSWORD :'devices_password';
CREATE USER automations WITH PASSWORD :'automations_password';
CREATE DATABASE devices OWNER devices;
CREATE DATABASE automations OWNER automations;
REVOKE ALL ON DATABASE devices FROM PUBLIC;
REVOKE ALL ON DATABASE automations FROM PUBLIC;
SQL
