-- +goose Up
ALTER TABLE ordering.outbox_messages
    ADD COLUMN IF NOT EXISTS trace_parent VARCHAR(128) NULL;

CREATE INDEX IF NOT EXISTS ix_outbox_processed_at
    ON ordering.outbox_messages (processed_at)
    WHERE processed_at IS NOT NULL;

-- +goose Down
DROP INDEX IF EXISTS ordering.ix_outbox_processed_at;
ALTER TABLE ordering.outbox_messages
    DROP COLUMN IF EXISTS trace_parent;
