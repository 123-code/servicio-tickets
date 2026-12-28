-- Scalability migration:
-- 1. Add lease_until so multiple replicas can claim EXPIRING rows atomically with FOR UPDATE SKIP LOCKED
--    without causing duplicate downstream calls, while automatically reclaiming rows if a pod crashes.
-- 2. Replace the full-table (status, created_at) index with tiny partial indexes that only index live
--    PENDING / EXPIRING rows, eliminating index write amplification on CONFIRMED / CANCELLED / EXPIRED history.
ALTER TABLE reservation
    ADD COLUMN lease_until TIMESTAMPTZ;

DROP INDEX IF EXISTS reservation_status_created;

CREATE INDEX reservation_pending_created ON reservation (created_at)
    WHERE status = 'PENDING';

CREATE INDEX reservation_expiring_lease ON reservation (lease_until)
    WHERE status = 'EXPIRING';
