-- +goose Up
-- +goose StatementBegin
CREATE OR REPLACE FUNCTION ordering.notify_outbox_event()
RETURNS TRIGGER AS $$
BEGIN
    PERFORM pg_notify('outbox_events', '');
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;
-- +goose StatementEnd

DROP TRIGGER IF EXISTS trg_outbox_notify ON ordering.outbox_messages;
CREATE TRIGGER trg_outbox_notify
    AFTER INSERT ON ordering.outbox_messages
    FOR EACH ROW
    EXECUTE FUNCTION ordering.notify_outbox_event();

-- +goose Down
DROP TRIGGER IF EXISTS trg_outbox_notify ON ordering.outbox_messages;
DROP FUNCTION IF EXISTS ordering.notify_outbox_event();
