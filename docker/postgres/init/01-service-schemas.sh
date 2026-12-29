#!/bin/sh
# Runs once, when the postgres-data volume is first initialised.
# Creates one login and one schema per service; a service can only use its own
# schema. Flyway (run by each service) creates the tables.
set -eu

for entry in order_service:orders inventory_service:inventory payment_service:payments notification_service:notifications; do
  role=${entry%%:*}
  schema=${entry#*:}
  psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<SQL
CREATE ROLE $role LOGIN PASSWORD '$SERVICE_DB_PASSWORD';
GRANT CONNECT ON DATABASE $POSTGRES_DB TO $role;
CREATE SCHEMA $schema AUTHORIZATION $role;
SQL
done
