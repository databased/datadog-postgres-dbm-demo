-- pg_stat_statements is pre-loaded via docker-compose command flags;
-- CREATE EXTENSION makes it queryable from SQL clients.
CREATE EXTENSION IF NOT EXISTS pg_stat_statements;

-- Events table: receives Kinesis events written by consumer.py
CREATE TABLE IF NOT EXISTS events (
    id              BIGSERIAL       PRIMARY KEY,
    event_type      VARCHAR(50)     NOT NULL,
    user_id         INTEGER         NOT NULL,
    order_id        INTEGER,
    amount          NUMERIC(10, 2),
    event_timestamp TIMESTAMPTZ,
    consumed_at     TIMESTAMPTZ     NOT NULL DEFAULT NOW()
);

-- Datadog monitoring user
CREATE USER datadog WITH PASSWORD 'datadog_monitoring';

-- pg_monitor grants access to all pg_stat_* views (PostgreSQL 10+)
GRANT pg_monitor TO datadog;

-- Datadog schema required for explain plan collection without superuser
CREATE SCHEMA IF NOT EXISTS datadog;
GRANT USAGE  ON SCHEMA datadog TO datadog;
GRANT CREATE ON SCHEMA datadog TO datadog;

-- explain_statement function: lets the Datadog Agent run EXPLAIN without superuser.
-- SECURITY DEFINER executes as the function owner (postgres), not the calling user.
CREATE OR REPLACE FUNCTION datadog.explain_statement(
    l_query TEXT, OUT explain JSON
) RETURNS SETOF JSON AS
$$
DECLARE
    curs REFCURSOR;
    plan JSON;
BEGIN
    OPEN curs FOR EXECUTE pg_catalog.concat('EXPLAIN (FORMAT JSON) ', l_query);
    FETCH curs INTO plan;
    CLOSE curs;
    RETURN QUERY SELECT plan;
END;
$$
LANGUAGE 'plpgsql'
RETURNS NULL ON NULL INPUT
SECURITY DEFINER;
