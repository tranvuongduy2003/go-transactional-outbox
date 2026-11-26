-- +goose Up
CREATE TABLE IF NOT EXISTS inventory.processed_messages (
    message_id   UUID        NOT NULL,
    consumer     TEXT        NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (message_id, consumer)
);

-- +goose Down
DROP TABLE IF EXISTS inventory.processed_messages;