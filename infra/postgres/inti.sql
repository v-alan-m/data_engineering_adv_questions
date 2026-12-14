-- Seeds OLTP tables for Scenario 2 (SCD Type 2 Watermark), Scenario 4 (Logical CDC),
-- and Scenario 8 (GDPR Crypto-Shredding PII Key Vault).

CREATE TABLE IF NOT EXISTS customers (
    user_id SERIAL PRIMARY KEY,
    plan_tier VARCHAR(32) NOT NULL,
    country_code CHAR(2) NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    deleted_at TIMESTAMPTZ NULL
);

INSERT INTO customers (plan_tier, country_code, updated_at) VALUES
    ('Free', 'DK', NOW() - INTERVAL '2 days'),
    ('Pro', 'SE', NOW() - INTERVAL '1 day'),
    ('Enterprise', 'DE', NOW() - INTERVAL '12 hours'),
    ('Pro', 'NO', NOW() - INTERVAL '2 hours');

CREATE TABLE IF NOT EXISTS loan_applications (
    loan_id VARCHAR(36) PRIMARY KEY,
    applicant_id VARCHAR(36) NOT NULL,
    status VARCHAR(32) NOT NULL,
    amount_cents BIGINT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Required for PostgreSQL logical replication DELETE propagation (full before-image)
ALTER TABLE loan_applications REPLICA IDENTITY FULL;

INSERT INTO loan_applications (loan_id, applicant_id, status, amount_cents) VALUES
    ('LN-1001', 'APP-901', 'APPROVED', 2500000),
    ('LN-1002', 'APP-902', 'PENDING', 1200000);

CREATE TABLE IF NOT EXISTS user_encryption_keys (
    user_id VARCHAR(64) PRIMARY KEY,
    wrapped_dek BYTEA NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS erasure_audit_log (
    salted_user_hash CHAR(64) PRIMARY KEY,
    erased_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Create logical replication publication for Debezium / WAL CDC drills
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'de_cdc_pub') THEN
        CREATE PUBLICATION de_cdc_pub FOR TABLE loan_applications, customers;
    END IF;
END
$$;
