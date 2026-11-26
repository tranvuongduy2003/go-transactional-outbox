-- +goose Up
CREATE INDEX IF NOT EXISTS ix_inbox_processed_at
    ON inventory.processed_messages (processed_at);

-- +goose Down
DROP INDEX IF EXISTS inventory.ix_inbox_processed_at;
