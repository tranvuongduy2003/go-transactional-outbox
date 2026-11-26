-- +goose Up
ALTER TABLE ordering.orders
ADD COLUMN IF NOT EXISTS version BIGINT NOT NULL DEFAULT 1;

-- +goose Down
ALTER TABLE ordering.orders
DROP COLUMN IF EXISTS version;
