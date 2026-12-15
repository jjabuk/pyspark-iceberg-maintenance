-- Polaris does not create its database schema itself; it must exist before the bootstrap
-- (from the Polaris Postgres guide). Polaris selects it through the JDBC driver's
-- currentSchema property, which defaults to POLARIS_SCHEMA.
CREATE SCHEMA IF NOT EXISTS polaris_schema;
