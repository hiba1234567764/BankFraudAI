#!/bin/sh
set -eu
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" --set=analyst_password="$ANALYST_PASSWORD" <<'SQL'
CREATE ROLE analyst LOGIN PASSWORD :'analyst_password';
GRANT CONNECT ON DATABASE bank TO analyst;
GRANT USAGE ON SCHEMA public TO analyst;
GRANT SELECT ON scores, fraud_cube, pipeline_runs TO analyst;
SQL
