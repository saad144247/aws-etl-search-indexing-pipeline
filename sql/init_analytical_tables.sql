CREATE TABLE IF NOT EXISTS curated_documents (
    document_id VARCHAR(128) PRIMARY KEY,
    source_system VARCHAR(64) NOT NULL,
    title TEXT NOT NULL,
    body_text TEXT NOT NULL,
    category VARCHAR(128) NOT NULL,
    author VARCHAR(256) NOT NULL,
    tags_json JSONB NOT NULL DEFAULT '[]'::jsonb,
    word_count INTEGER NOT NULL CHECK (word_count >= 0),
    content_hash VARCHAR(64) NOT NULL,
    source_ingested_at TIMESTAMPTZ NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    batch_id VARCHAR(128) NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_curated_documents_category
    ON curated_documents (category);

CREATE INDEX IF NOT EXISTS idx_curated_documents_source_system
    ON curated_documents (source_system);

CREATE INDEX IF NOT EXISTS idx_curated_documents_ingested_at
    ON curated_documents (source_ingested_at DESC);

CREATE INDEX IF NOT EXISTS idx_curated_documents_content_hash
    ON curated_documents (content_hash);