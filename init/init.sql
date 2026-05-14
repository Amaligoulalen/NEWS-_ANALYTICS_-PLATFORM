-- ============================================================
-- NEWS ANALYTICS PLATFORM — DATABASE INITIALIZATION
-- init.sql — runs at PostgreSQL container first start
-- ============================================================

-- Create Airflow database (separate from app DB)
CREATE DATABASE airflow;

-- ============================================================
-- Switch to news_analytics database
-- ============================================================
\c news_analytics;

-- ============================================================
-- EXTENSION
-- ============================================================
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
CREATE EXTENSION IF NOT EXISTS "pg_trgm";

-- ============================================================
-- TABLE: articles (Silver layer — cleaned articles)
-- ============================================================
CREATE TABLE IF NOT EXISTS articles (
    id               UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    title            TEXT NOT NULL,
    author           VARCHAR(255),
    published_date   TIMESTAMP,
    category         VARCHAR(100),
    content          TEXT,
    source           VARCHAR(100) NOT NULL,
    url              TEXT UNIQUE NOT NULL,
    language         VARCHAR(10),
    word_count       INTEGER,
    content_hash     VARCHAR(64),
    ingestion_layer  VARCHAR(20) DEFAULT 'batch',
    bronze_path      TEXT,
    silver_path      TEXT,
    created_at       TIMESTAMP DEFAULT NOW(),
    updated_at       TIMESTAMP DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_articles_source      ON articles(source);
CREATE INDEX IF NOT EXISTS idx_articles_published   ON articles(published_date);
CREATE INDEX IF NOT EXISTS idx_articles_category    ON articles(category);
CREATE INDEX IF NOT EXISTS idx_articles_language    ON articles(language);
CREATE INDEX IF NOT EXISTS idx_articles_created     ON articles(created_at);

-- ============================================================
-- TABLE: article_trends (Gold — daily source trends)
-- ============================================================
CREATE TABLE IF NOT EXISTS article_trends (
    id           SERIAL PRIMARY KEY,
    trend_date   DATE NOT NULL,
    source       VARCHAR(100) NOT NULL,
    category     VARCHAR(100),
    article_count INTEGER DEFAULT 0,
    avg_word_count FLOAT,
    computed_at  TIMESTAMP DEFAULT NOW(),
    UNIQUE(trend_date, source, category)
);

CREATE INDEX IF NOT EXISTS idx_trends_date   ON article_trends(trend_date);
CREATE INDEX IF NOT EXISTS idx_trends_source ON article_trends(source);

-- ============================================================
-- TABLE: source_statistics (Gold — per-source aggregates)
-- ============================================================
CREATE TABLE IF NOT EXISTS source_statistics (
    id                SERIAL PRIMARY KEY,
    source            VARCHAR(100) UNIQUE NOT NULL,
    total_articles    INTEGER DEFAULT 0,
    avg_word_count    FLOAT,
    top_category      VARCHAR(100),
    languages_detected TEXT[],
    last_scraped_at   TIMESTAMP,
    computed_at       TIMESTAMP DEFAULT NOW()
);

-- ============================================================
-- TABLE: keyword_frequency (Gold — keyword analytics)
-- ============================================================
CREATE TABLE IF NOT EXISTS keyword_frequency (
    id           SERIAL PRIMARY KEY,
    keyword      VARCHAR(200) NOT NULL,
    frequency    INTEGER DEFAULT 0,
    source       VARCHAR(100),
    trend_date   DATE NOT NULL,
    computed_at  TIMESTAMP DEFAULT NOW(),
    UNIQUE(keyword, source, trend_date)
);

CREATE INDEX IF NOT EXISTS idx_keywords_keyword ON keyword_frequency(keyword);
CREATE INDEX IF NOT EXISTS idx_keywords_date    ON keyword_frequency(trend_date);
CREATE INDEX IF NOT EXISTS idx_keywords_source  ON keyword_frequency(source);

-- ============================================================
-- TABLE: articles_per_day (Gold — daily volume)
-- ============================================================
CREATE TABLE IF NOT EXISTS articles_per_day (
    id            SERIAL PRIMARY KEY,
    article_date  DATE UNIQUE NOT NULL,
    total_count   INTEGER DEFAULT 0,
    batch_count   INTEGER DEFAULT 0,
    stream_count  INTEGER DEFAULT 0,
    computed_at   TIMESTAMP DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_apd_date ON articles_per_day(article_date);

-- ============================================================
-- TABLE: rejected_articles (Data Quality — failed records)
-- ============================================================
CREATE TABLE IF NOT EXISTS rejected_articles (
    id              SERIAL PRIMARY KEY,
    raw_data        JSONB NOT NULL,
    rejection_reason VARCHAR(255) NOT NULL,
    source          VARCHAR(100),
    url             TEXT,
    rejected_at     TIMESTAMP DEFAULT NOW(),
    pipeline_run_id VARCHAR(100)
);

CREATE INDEX IF NOT EXISTS idx_rejected_reason ON rejected_articles(rejection_reason);
CREATE INDEX IF NOT EXISTS idx_rejected_source ON rejected_articles(source);

-- ============================================================
-- TABLE: pipeline_logs (Governance — pipeline execution logs)
-- ============================================================
CREATE TABLE IF NOT EXISTS pipeline_logs (
    id              SERIAL PRIMARY KEY,
    pipeline_name   VARCHAR(100) NOT NULL,
    dag_id          VARCHAR(100),
    task_id         VARCHAR(100),
    run_id          VARCHAR(200),
    status          VARCHAR(50) NOT NULL,
    records_in      INTEGER DEFAULT 0,
    records_out     INTEGER DEFAULT 0,
    records_rejected INTEGER DEFAULT 0,
    source_layer    VARCHAR(20),
    target_layer    VARCHAR(20),
    error_message   TEXT,
    started_at      TIMESTAMP DEFAULT NOW(),
    finished_at     TIMESTAMP,
    duration_seconds FLOAT
);

CREATE INDEX IF NOT EXISTS idx_logs_pipeline ON pipeline_logs(pipeline_name);
CREATE INDEX IF NOT EXISTS idx_logs_status   ON pipeline_logs(status);
CREATE INDEX IF NOT EXISTS idx_logs_started  ON pipeline_logs(started_at);

-- ============================================================
-- TABLE: pipeline_metadata (Governance — lineage & metadata)
-- ============================================================
CREATE TABLE IF NOT EXISTS pipeline_metadata (
    id              SERIAL PRIMARY KEY,
    entity_type     VARCHAR(50) NOT NULL,
    entity_name     VARCHAR(200) NOT NULL,
    layer           VARCHAR(20),
    source_path     TEXT,
    target_path     TEXT,
    transformation  TEXT,
    record_count    INTEGER,
    schema_version  VARCHAR(20) DEFAULT '1.0',
    tags            TEXT[],
    created_by      VARCHAR(100) DEFAULT 'airflow',
    created_at      TIMESTAMP DEFAULT NOW()
);

-- ============================================================
-- SEED: Initial source_statistics rows
-- ============================================================
INSERT INTO source_statistics (source, total_articles, avg_word_count, computed_at)
VALUES
    ('hespress',   0, 0, NOW()),
    ('bbc',        0, 0, NOW()),
    ('reuters',    0, 0, NOW()),
    ('aljazeera',  0, 0, NOW())
ON CONFLICT (source) DO NOTHING;

-- ============================================================
-- VIEWS — convenient analytics views
-- ============================================================

CREATE OR REPLACE VIEW v_daily_article_counts AS
SELECT
    DATE(published_date) AS article_date,
    source,
    COUNT(*) AS article_count
FROM articles
WHERE published_date IS NOT NULL
GROUP BY DATE(published_date), source
ORDER BY article_date DESC;

CREATE OR REPLACE VIEW v_top_categories AS
SELECT
    category,
    source,
    COUNT(*) AS cnt
FROM articles
WHERE category IS NOT NULL
GROUP BY category, source
ORDER BY cnt DESC;

CREATE OR REPLACE VIEW v_source_summary AS
SELECT
    source,
    COUNT(*) AS total,
    AVG(word_count)::INTEGER AS avg_words,
    MIN(published_date) AS earliest,
    MAX(published_date) AS latest,
    MAX(created_at) AS last_ingested
FROM articles
GROUP BY source;

GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA public TO newsadmin;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA public TO newsadmin;