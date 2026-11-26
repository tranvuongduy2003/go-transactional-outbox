-- +goose Up
ALTER TABLE ordering.outbox_messages
ADD COLUMN IF NOT EXISTS attempt_count INTEGER DEFAULT 0 NOT NULL,
ADD COLUMN IF NOT EXISTS last_error TEXT,
ADD COLUMN IF NOT EXISTS next_attempt_at TIMESTAMP WITH TIME ZONE,
ADD COLUMN IF NOT EXISTS failed_at TIMESTAMP WITH TIME ZONE;

DROP INDEX IF EXISTS ordering.ix_outbox_unprocessed;
CREATE INDEX IF NOT EXISTS ix_outbox_unprocessed ON ordering.outbox_messages (occurred_at)
WHERE
    processed_at IS NULL
    AND failed_at IS NULL;

-- +goose Down
DROP INDEX IF EXISTS ordering.ix_outbox_unprocessed;
CREATE INDEX IF NOT EXISTS ix_outbox_unprocessed ON ordering.outbox_messages (occurred_at)
WHERE
    processed_at IS NULL;

ALTER TABLE ordering.outbox_messages
DROP COLUMN IF EXISTS attempt_count,
DROP COLUMN IF EXISTS last_error,
DROP COLUMN IF EXISTS next_attempt_at,
DROP COLUMN IF EXISTS failed_at;