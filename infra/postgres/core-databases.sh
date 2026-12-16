#!/bin/bash
# Database per service: each one has its own database and its own user.
set -e
for svc in payment kitchen delivery analytics; do
  psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d postgres \
    -c "CREATE ROLE $svc LOGIN PASSWORD '$svc'" \
    -c "CREATE DATABASE $svc OWNER $svc" \
    -c "REVOKE CONNECT ON DATABASE $svc FROM PUBLIC"
done
