-- Our record of every reservation attempt, keyed by the client's operationId (idempotency key).
CREATE TABLE reservation (
    operation_id   VARCHAR(100) PRIMARY KEY,
    event_id       VARCHAR(50)  NOT NULL,
    customer_id    VARCHAR(50)  NOT NULL,
    ticket_id      VARCHAR(50)  NOT NULL,
    status         VARCHAR(16)  NOT NULL
        CHECK (status IN ('PENDING', 'CONFIRMED', 'CANCELLED', 'EXPIRING', 'EXPIRED')),
    reservation_id VARCHAR(100) UNIQUE,
    created_at     TIMESTAMPTZ  NOT NULL
);

-- A reservation is "live" while it holds (or may hold) a ticket at the provider.
-- These two partial unique indexes make the database refuse, even under concurrency:
--   * a second live ticket for the same customer on the same event
--   * a second live customer on the same ticket
CREATE UNIQUE INDEX one_ticket_per_customer ON reservation (event_id, customer_id)
    WHERE status IN ('PENDING', 'CONFIRMED', 'EXPIRING');
CREATE UNIQUE INDEX one_customer_per_ticket ON reservation (event_id, ticket_id)
    WHERE status IN ('PENDING', 'CONFIRMED', 'EXPIRING');

-- The reconciler scans for old PENDING / EXPIRING rows.
CREATE INDEX reservation_status_created ON reservation (status, created_at);
