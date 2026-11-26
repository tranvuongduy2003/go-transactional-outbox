-- +goose Up
CREATE TABLE IF NOT EXISTS inventory.order_reservations (
    order_id          BIGINT      PRIMARY KEY,
    product_id        BIGINT      NOT NULL,
    quantity          INTEGER     NOT NULL,
    status            VARCHAR(20) NOT NULL,
    aggregate_version BIGINT      NOT NULL,
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- +goose Down
DROP TABLE IF EXISTS inventory.order_reservations;
