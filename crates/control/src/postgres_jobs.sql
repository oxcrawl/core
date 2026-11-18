CREATE TABLE IF NOT EXISTS crawls (
    id TEXT PRIMARY KEY,
    tenant TEXT NOT NULL,
    status TEXT NOT NULL,
    idempotency_key TEXT,
    webhook_url TEXT,
    webhook_result TEXT,
    payload_json TEXT NOT NULL,
    created_at BIGINT NOT NULL,
    remaining BIGINT NOT NULL DEFAULT 0,
    enqueued BIGINT NOT NULL DEFAULT 0,
    page_limit BIGINT NOT NULL DEFAULT 0,
    UNIQUE (tenant, idempotency_key)
);
CREATE TABLE IF NOT EXISTS pages (
    crawl_id TEXT NOT NULL REFERENCES crawls(id) ON DELETE CASCADE,
    seq BIGINT NOT NULL,
    body_json TEXT NOT NULL,
    PRIMARY KEY (crawl_id, seq)
);
CREATE TABLE IF NOT EXISTS page_items (
    crawl_id TEXT NOT NULL REFERENCES crawls(id) ON DELETE CASCADE,
    item_id TEXT NOT NULL,
    seq BIGINT NOT NULL,
    PRIMARY KEY (crawl_id, item_id)
);
CREATE TABLE IF NOT EXISTS events (
    crawl_id TEXT NOT NULL REFERENCES crawls(id) ON DELETE CASCADE,
    seq BIGINT NOT NULL,
    body_json TEXT NOT NULL,
    PRIMARY KEY (crawl_id, seq)
);
CREATE TABLE IF NOT EXISTS seen (
    crawl_id TEXT NOT NULL REFERENCES crawls(id) ON DELETE CASCADE,
    url TEXT NOT NULL,
    PRIMARY KEY (crawl_id, url)
);
CREATE TABLE IF NOT EXISTS finished (
    crawl_id TEXT NOT NULL REFERENCES crawls(id) ON DELETE CASCADE,
    item_id TEXT NOT NULL,
    PRIMARY KEY (crawl_id, item_id)
);
