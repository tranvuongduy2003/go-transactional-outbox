-- +goose Up
CREATE INDEX IF NOT EXISTS ix_outbox_unprocessed ON ordering.outbox_messages (occurred_at)
WHERE
    processed_at IS NULL;

-- +goose Down
DROP INDEX IF EXISTS ordering.ix_outbox_unprocessed;