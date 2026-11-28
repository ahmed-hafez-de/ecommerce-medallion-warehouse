#!/usr/bin/env bash
set -euo pipefail

psql -v ON_ERROR_STOP=1 \
     -v warehouse_user="${WAREHOUSE_USER}" \
     -v warehouse_password="${WAREHOUSE_PASSWORD}" \
     -v warehouse_db="${WAREHOUSE_DB}" \
     --username "${POSTGRES_USER}" --dbname "${POSTGRES_DB}" <<-EOSQL
SELECT format('CREATE ROLE %I WITH LOGIN PASSWORD %L', :'warehouse_user', :'warehouse_password')
  WHERE NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = :'warehouse_user')
\gexec

SELECT format('CREATE DATABASE %I OWNER %I', :'warehouse_db', :'warehouse_user')
  WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = :'warehouse_db')
\gexec

GRANT ALL PRIVILEGES ON DATABASE :"warehouse_db" TO :"warehouse_user";
EOSQL
