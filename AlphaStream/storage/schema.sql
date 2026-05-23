-- AlphaStream relational schema (reference / manual bootstrap).
-- Primary schema management: Alembic migrations.

CREATE TABLE IF NOT EXISTS securities (
    id SERIAL PRIMARY KEY,
    ticker VARCHAR(32) NOT NULL UNIQUE,
    name TEXT,
    exchange VARCHAR(64),
    sector VARCHAR(128),
    cik VARCHAR(20),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS daily_prices (
    id BIGSERIAL PRIMARY KEY,
    ticker VARCHAR(32) NOT NULL,
    date DATE NOT NULL,
    open NUMERIC(20, 8),
    high NUMERIC(20, 8),
    low NUMERIC(20, 8),
    close NUMERIC(20, 8),
    volume BIGINT,
    adjusted_close NUMERIC(20, 8),
    source VARCHAR(64) NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_daily_prices_ticker_date_source UNIQUE (ticker, date, source)
);

CREATE INDEX IF NOT EXISTS ix_daily_prices_ticker_date ON daily_prices (ticker, date);

CREATE TABLE IF NOT EXISTS macro_indicators (
    id BIGSERIAL PRIMARY KEY,
    series_id VARCHAR(64) NOT NULL,
    date DATE NOT NULL,
    value NUMERIC(30, 10),
    unit VARCHAR(64),
    source VARCHAR(64) NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_macro_series_date_source UNIQUE (series_id, date, source)
);

CREATE INDEX IF NOT EXISTS ix_macro_series_date ON macro_indicators (series_id, date);

CREATE TABLE IF NOT EXISTS filings (
    id BIGSERIAL PRIMARY KEY,
    cik VARCHAR(20) NOT NULL,
    company_name TEXT,
    form_type VARCHAR(16) NOT NULL,
    filed_date DATE,
    period_of_report DATE,
    filing_url TEXT NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_filings_url UNIQUE (filing_url)
);

CREATE INDEX IF NOT EXISTS ix_filings_cik_form ON filings (cik, form_type);

CREATE TABLE IF NOT EXISTS pipeline_runs (
    id BIGSERIAL PRIMARY KEY,
    started_at TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ,
    tickers TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[],
    sources TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[],
    total_records BIGINT NOT NULL DEFAULT 0,
    errors JSONB NOT NULL DEFAULT '[]'::jsonb,
    source_breakdown JSONB NOT NULL DEFAULT '{}'::jsonb,
    latency_ms BIGINT,
    status VARCHAR(32) NOT NULL DEFAULT 'running'
);

CREATE INDEX IF NOT EXISTS ix_pipeline_runs_started ON pipeline_runs (started_at DESC);
