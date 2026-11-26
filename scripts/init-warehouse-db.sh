#!/usr/bin/env bash
set -euo pipefail

psql -v ON_ERROR_STOP=1 \
     -v warehouse_user="$WAREHOUSE_USER" \
     -v warehouse_password="$WAREHOUSE_PASSWORD" \
     -v warehouse_db="$WAREHOUSE_DB" \
     --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
    CREATE ROLE :warehouse_user WITH LOGIN PASSWORD :'warehouse_password';
    CREATE DATABASE :warehouse_db OWNER :warehouse_user;
    GRANT ALL PRIVILEGES ON DATABASE :warehouse_db TO :warehouse_user;
EOSQL
