-- +goose Up
CREATE TABLE IF NOT EXISTS ordering.outbox_messages (
    id           UUID         PRIMARY KEY,
    type         VARCHAR(200) NOT NULL,
    payload      JSONB        NOT NULL,
    occurred_at  TIMESTAMPTZ  NOT NULL,
    processed_at TIMESTAMPTZ  NULL
);

-- +goose Down
DROP TABLE IF EXISTS ordering.outbox_messages;