-- Read-only database user for the Grafana dashboard.
-- Runs automatically when the database is created. On an existing database run it once:
--   docker compose exec db psql -U agro -d agro -f /docker-entrypoint-initdb.d/02_roles.sql
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'grafana_reader') THEN
        CREATE ROLE grafana_reader LOGIN PASSWORD 'grafana_local_dev';
    END IF;
END
$$;

GRANT CONNECT ON DATABASE agro TO grafana_reader;
GRANT USAGE ON SCHEMA public TO grafana_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO grafana_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO grafana_reader;
