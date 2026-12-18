
CREATE TABLE transactions (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),

    job_id UUID NOT NULL REFERENCES jobs(id),

    transaction_id VARCHAR(100) NOT NULL,
    customer_id VARCHAR(100) NOT NULL,

    amount NUMERIC(18, 2) NOT NULL
        CHECK (amount >= 0),

    currency VARCHAR(3) NOT NULL,

    source_file TEXT NOT NULL,
    line_number BIGINT NOT NULL
        CHECK (line_number > 0),

    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT uq_transaction_source
        UNIQUE (job_id, source_file, line_number)
);

CREATE INDEX idx_transactions_job_id
    ON transactions(job_id);

CREATE INDEX idx_transactions_customer_id
    ON transactions(customer_id);

CREATE INDEX idx_transactions_transaction_id
    ON transactions(transaction_id);


CREATE TABLE failed_records (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),

    job_id UUID NOT NULL REFERENCES jobs(id),

    source_file TEXT NOT NULL,

    line_number BIGINT NOT NULL
        CHECK (line_number > 0),

    raw_data TEXT NOT NULL,

    error_message TEXT NOT NULL,

    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT uq_failed_record_source
        UNIQUE (job_id, source_file, line_number)
);

CREATE INDEX idx_failed_records_job_id
    ON failed_records(job_id);
