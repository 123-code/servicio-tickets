package com.tickets;

import io.github.resilience4j.bulkhead.BulkheadFullException;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

/**
 * The provider owns the inventory (other channels sell from it too), so its reserve call is the only atomic
 * "is it still available?" check that counts. We never pre-check availability (it's advisory and would race),
 * and we never report success unless the provider confirmed.
 *
 * Lifecycle of one operationId:
 *   PENDING   -> CONFIRMED   provider said 201
 *   PENDING   -> (deleted)   provider said a definitive no (409/404) or call never left the JVM (open breaker/bulkhead)
 *   PENDING   -> EXPIRING -> EXPIRED   outcome unknown and the client never retried: reconciler releases it
 *   CONFIRMED -> CANCELLED   provider confirmed the cancellation
 */
@Service
class ReservationService {

    enum Status { PENDING, CONFIRMED, CANCELLED, EXPIRING, EXPIRED }

    record Reservation(String reservationId, String eventId, String ticketId, String customerId, Status status) {}

    private record Row(String operationId, String eventId, String customerId, String ticketId,
                       Status status, String reservationId) {
        boolean sameRequest(String eventId, String customerId, String ticketId) {
            return this.eventId.equals(eventId) && this.customerId.equals(customerId) && this.ticketId.equals(ticketId);
        }

        Reservation toReservation() {
            return new Reservation(reservationId, eventId, ticketId, customerId, status);
        }
    }

    /**
     * Bounded, short-TTL, singleflight availability cache storing raw UTF-8 JSON bytes.
     * Prevents thundering herds and multi-GB Jackson heap spikes while degrading to stale data on outages.
     */
    static final class AvailabilityCache {
        private record Entry(byte[] payload, long fetchedAtNanos) {}

        private final long ttlNanos;
        private final int maxEvents;
        private final ConcurrentHashMap<String, Entry> entries = new ConcurrentHashMap<>();
        private final ConcurrentLinkedQueue<String> insertionOrder = new ConcurrentLinkedQueue<>();
        private final ConcurrentHashMap<String, CompletableFuture<byte[]>> inFlight = new ConcurrentHashMap<>();

        AvailabilityCache(Duration ttl, int maxEvents) {
            this.ttlNanos = Math.max(0L, ttl.toNanos());
            this.maxEvents = Math.max(1, maxEvents);
        }

        byte[] get(String eventId, Supplier<byte[]> loader) {
            Entry cached = entries.get(eventId);
            if (cached != null && ttlNanos > 0 && (System.nanoTime() - cached.fetchedAtNanos()) < ttlNanos) {
                return cached.payload();
            }

            // Singleflight: only one virtual thread fetches per eventId when missing or expired.
            var promise = new CompletableFuture<byte[]>();
            var existing = inFlight.putIfAbsent(eventId, promise);
            if (existing != null) {
                return await(existing);
            }

            try {
                byte[] fresh = loader.get();
                putBounded(eventId, new Entry(fresh, System.nanoTime()));
                promise.complete(fresh);
                return fresh;
            } catch (ApiException e) {
                if (e.status == HttpStatus.NOT_FOUND) {
                    entries.remove(eventId);
                }
                promise.completeExceptionally(e);
                throw e;
            } catch (RuntimeException e) {
                // Availability is advisory by contract, so a slightly stale answer beats an error. Reservations never use it.
                Entry stale = entries.get(eventId);
                if (stale != null) {
                    entries.put(eventId, new Entry(stale.payload(), System.nanoTime()));
                    promise.complete(stale.payload());
                    return stale.payload();
                }
                var unavailable = new ApiException(HttpStatus.SERVICE_UNAVAILABLE, "Event service unavailable");
                promise.completeExceptionally(unavailable);
                throw unavailable;
            } catch (Throwable t) {
                promise.completeExceptionally(t);
                throw t;
            } finally {
                inFlight.remove(eventId, promise);
            }
        }

        private void putBounded(String eventId, Entry entry) {
            if (entries.put(eventId, entry) == null) {
                insertionOrder.add(eventId);
                while (entries.size() > maxEvents) {
                    String oldest = insertionOrder.poll();
                    if (oldest == null) {
                        break;
                    }
                    if (oldest.equals(eventId)) {
                        insertionOrder.add(oldest);
                        break;
                    }
                    entries.remove(oldest);
                }
            }
        }

        private static byte[] await(CompletableFuture<byte[]> future) {
            try {
                return future.join();
            } catch (CompletionException e) {
                if (e.getCause() instanceof RuntimeException re) {
                    throw re;
                }
                if (e.getCause() instanceof Error err) {
                    throw err;
                }
                throw e;
            }
        }

        void clear() {
            entries.clear();
            insertionOrder.clear();
        }

        int size() {
            return entries.size();
        }
    }

    private static final Logger log = LoggerFactory.getLogger(ReservationService.class);
    private static final String COLUMNS = "operation_id, event_id, customer_id, ticket_id, status, reservation_id";
    private static final String EVENTS_UNAVAILABLE_MSG =
            "Reservation not completed: event service unavailable. Retrying with the same operationId is safe";

    private final JdbcClient db;
    private final CustomerClient customers;
    private final EventsClient events;
    private final CircuitBreakerRegistry circuitBreakers;
    private final AvailabilityCache availabilityCache;
    private final Duration abandonedAfter;
    private final int reconcilerBatchSize;
    private final int reconcilerMaxBatches;
    private final int reconcilerConcurrency;
    private final Duration reconcilerLeaseDuration;

    ReservationService(
            JdbcClient db,
            CustomerClient customers,
            EventsClient events,
            CircuitBreakerRegistry circuitBreakers,
            @Value("${clients.events.availability-cache-ttl:1s}") Duration availabilityCacheTtl,
            @Value("${clients.events.availability-cache-max-events:1000}") int availabilityCacheMaxEvents,
            @Value("${reconciler.abandoned-after:2m}") Duration abandonedAfter,
            @Value("${reconciler.batch-size:200}") int reconcilerBatchSize,
            @Value("${reconciler.max-batches-per-run:25}") int reconcilerMaxBatches,
            @Value("${reconciler.concurrency:32}") int reconcilerConcurrency,
            @Value("${reconciler.lease-duration:60s}") Duration reconcilerLeaseDuration) {
        this.db = db;
        this.customers = customers;
        this.events = events;
        this.circuitBreakers = circuitBreakers;
        this.availabilityCache = new AvailabilityCache(availabilityCacheTtl, availabilityCacheMaxEvents);
        this.abandonedAfter = abandonedAfter;
        this.reconcilerBatchSize = Math.max(1, reconcilerBatchSize);
        this.reconcilerMaxBatches = Math.max(1, reconcilerMaxBatches);
        this.reconcilerConcurrency = Math.max(1, reconcilerConcurrency);
        this.reconcilerLeaseDuration = reconcilerLeaseDuration;
    }

    byte[] availability(String eventId) {
        return availabilityCache.get(eventId, () -> events.availability(eventId));
    }

    void clearAvailabilityCache() {
        availabilityCache.clear();
    }

    int availabilityCacheSize() {
        return availabilityCache.size();
    }

    Reservation reserve(String eventId, String customerId, String ticketId, String operationId) {
        List<Row> related = findOperationOrLiveClashes(eventId, customerId, ticketId, operationId);
        Optional<Row> previous = related.stream()
                .filter(r -> r.operationId().equals(operationId))
                .findFirst();
        if (previous.isPresent()) {
            Row row = previous.get();
            if (!row.sameRequest(eventId, customerId, ticketId)) {
                throw conflict("operationId already used for a different request: " + operationId);
            }
            switch (row.status()) {
                case CONFIRMED -> { return row.toReservation(); } // a repeated request gets the same reservation, not a new one
                case CANCELLED -> throw conflict("Reservation already cancelled: " + row.reservationId());
                case EXPIRING, EXPIRED -> throw conflict("Operation expired, use a new operationId: " + operationId);
                case PENDING -> { } // the last attempt's outcome is unknown; re-sending the same operationId is safe
            }
        } else {
            // Fast-reject local clashes before calling Customer Service or attempting a doomed INSERT.
            // Keeps fail-closed safety (rejected callers never reserve anything) while shielding Customer Service
            // and Postgres from stampede losers hammering already-taken seats.
            if (related.stream().anyMatch(r -> r.customerId().equals(customerId))) {
                throw conflict("Customer already has reservation for event");
            }
            if (related.stream().anyMatch(r -> r.ticketId().equals(ticketId))) {
                throw conflict("Ticket already reserved: " + ticketId);
            }
            // Fast-fail new attempts when the events breaker is already OPEN: avoids hammering Customer Service
            // and avoids locking tickets/customers in PENDING for requests that will never touch the network.
            if (isEventsCircuitOpen()) {
                throw eventsUnavailable();
            }
        }

        requireEnabled(customerId);
        boolean newlyClaimed = previous.isEmpty();
        if (newlyClaimed) {
            claim(eventId, customerId, ticketId, operationId);
        }
        return confirmWithProvider(eventId, customerId, ticketId, operationId, newlyClaimed);
    }

    void cancel(String eventId, String reservationId) {
        Row row = db.sql("SELECT " + COLUMNS + " FROM reservation WHERE reservation_id = :r AND event_id = :e")
                .param("r", reservationId).param("e", eventId)
                .query(Row.class)
                .optional()
                .orElseThrow(() -> new ApiException(HttpStatus.NOT_FOUND, "Reservation not found: " + reservationId));
        if (row.status() == Status.CANCELLED) {
            return; // repeating a cancellation has no further effects
        }

        // Provider first, our record second: if the provider can't confirm, the reservation stays active on both sides.
        try {
            events.cancel(eventId, reservationId);
        } catch (ApiException e) {
            if (e.status != HttpStatus.NOT_FOUND) {
                throw e;
            }
            log.warn("provider has no reservation {}, marking it cancelled locally", reservationId);
        } catch (RuntimeException e) {
            throw new ApiException(HttpStatus.SERVICE_UNAVAILABLE,
                    "Cancellation not completed: event service unavailable. The reservation is still active");
        }
        move(row.operationId(), Status.CONFIRMED, Status.CANCELLED);
    }

    /**
     * Releases tickets held for attempts whose outcome was never learned (timeout, crash) and never retried.
     * Claims bounded batches atomically with FOR UPDATE SKIP LOCKED + lease_until so multiple replicas
     * drain backlogs in parallel without duplicate downstream calls or unbounded memory usage.
     */
    @Scheduled(fixedDelay = 30_000)
    void releaseAbandoned() {
        if (isEventsCircuitOpen()) {
            return;
        }
        for (int batch = 0; batch < reconcilerMaxBatches; batch++) {
            OffsetDateTime now = OffsetDateTime.now();
            List<Row> claimed = claimAbandonedBatch(now);
            if (claimed.isEmpty()) {
                break;
            }
            boolean sawOutage = processReconcileBatch(claimed);
            if (sawOutage || claimed.size() < reconcilerBatchSize || isEventsCircuitOpen()) {
                break;
            }
        }
    }

    private List<Row> claimAbandonedBatch(OffsetDateTime now) {
        return db.sql("WITH claimed AS ("
                        + "SELECT operation_id FROM reservation "
                        + "WHERE (status = 'PENDING' AND created_at < :cutoff) "
                        + "   OR (status = 'EXPIRING' AND (lease_until IS NULL OR lease_until < :now)) "
                        + "ORDER BY created_at "
                        + "LIMIT :batchSize "
                        + "FOR UPDATE SKIP LOCKED) "
                        + "UPDATE reservation r "
                        + "SET status = 'EXPIRING', lease_until = :leaseUntil "
                        + "FROM claimed c "
                        + "WHERE r.operation_id = c.operation_id "
                        + "RETURNING r.operation_id, r.event_id, r.customer_id, r.ticket_id, r.status, r.reservation_id")
                .param("cutoff", now.minus(abandonedAfter))
                .param("now", now)
                .param("batchSize", reconcilerBatchSize)
                .param("leaseUntil", now.plus(reconcilerLeaseDuration))
                .query(Row.class)
                .list();
    }

    private boolean processReconcileBatch(List<Row> claimed) {
        var sawOutage = new AtomicBoolean(false);
        if (claimed.size() == 1 || reconcilerConcurrency <= 1) {
            for (Row row : claimed) {
                if (!reconcileRow(row)) {
                    sawOutage.set(true);
                    if (isEventsCircuitOpen()) {
                        break;
                    }
                }
            }
            return sawOutage.get();
        }

        var permits = new Semaphore(reconcilerConcurrency);
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            for (Row row : claimed) {
                pool.submit(() -> {
                    try {
                        permits.acquire();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        sawOutage.set(true);
                        return;
                    }
                    try {
                        if (isEventsCircuitOpen()) {
                            sawOutage.set(true);
                            return;
                        }
                        if (!reconcileRow(row)) {
                            sawOutage.set(true);
                        }
                    } finally {
                        permits.release();
                    }
                });
            }
        }
        return sawOutage.get();
    }

    private boolean reconcileRow(Row row) {
        try {
            // Replaying the operationId returns the provider's reservation if one exists; then we give it back.
            var held = events.reserve(row.eventId(), row.customerId(), row.ticketId(), row.operationId());
            events.cancel(row.eventId(), held.reservationId());
        } catch (ApiException nothingHeld) {
            // 404/409: the provider holds nothing for this operation
        } catch (RuntimeException unavailable) {
            return false; // stays EXPIRING until lease_until expires; next run tries again
        }
        db.sql("UPDATE reservation SET status = 'EXPIRED', lease_until = NULL "
                        + "WHERE operation_id = :op AND status = 'EXPIRING'")
                .param("op", row.operationId())
                .update();
        return true;
    }

    private void requireEnabled(String customerId) {
        CustomerClient.Customer customer;
        try {
            customer = customers.get(customerId);
        } catch (ApiException e) {
            throw e;
        } catch (RuntimeException e) {
            // Fail closed: no cached fallback, a customer blocked a minute ago must not slip through.
            throw new ApiException(HttpStatus.SERVICE_UNAVAILABLE, "Reservation not completed: customer service unavailable");
        }
        if (!"ACTIVE".equals(customer.status())) {
            throw new ApiException(HttpStatus.UNPROCESSABLE_ENTITY,
                    "Customer not enabled to reserve: " + customerId + " (" + customer.status() + ")");
        }
    }

    /** Records the attempt as PENDING (live); the partial unique indexes reject any clash, even under concurrency. */
    private void claim(String eventId, String customerId, String ticketId, String operationId) {
        try {
            db.sql("INSERT INTO reservation (operation_id, event_id, customer_id, ticket_id, status, created_at) "
                            + "VALUES (:op, :e, :c, :t, 'PENDING', :now)")
                    .param("op", operationId).param("e", eventId).param("c", customerId).param("t", ticketId)
                    .param("now", OffsetDateTime.now())
                    .update();
        } catch (DuplicateKeyException e) {
            // Re-read only to tell the caller which rule they hit.
            List<Row> clashes = findOperationOrLiveClashes(eventId, customerId, ticketId, operationId);
            if (clashes.stream().anyMatch(r -> r.operationId().equals(operationId))) {
                throw conflict("Operation already in progress: " + operationId);
            }
            if (clashes.stream().anyMatch(r -> r.customerId().equals(customerId))) {
                throw conflict("Customer already has reservation for event");
            }
            throw conflict("Ticket already reserved: " + ticketId);
        }
    }

    private Reservation confirmWithProvider(String eventId, String customerId, String ticketId,
                                            String operationId, boolean newlyClaimed) {
        EventsClient.Reservation confirmed;
        EventsClient.NETWORK_ATTEMPTED.remove();
        try {
            confirmed = events.reserve(eventId, customerId, ticketId, operationId);
        } catch (ApiException rejected) {
            // Definitive no (sold on another channel, unknown ticket...): nothing is held, forget the attempt.
            deletePending(operationId);
            throw rejected;
        } catch (CallNotPermittedException | BulkheadFullException neverSent) {
            // Only safe to release a newly-claimed PENDING row if ZERO retry attempts reached the network.
            // If attempt 1 hit the network and timed out/5xx'd before attempt 2 saw an OPEN breaker,
            // the outcome is genuinely unknown and the PENDING row must stay for retry/reconciler.
            if (newlyClaimed && !Boolean.TRUE.equals(EventsClient.NETWORK_ATTEMPTED.get())) {
                deletePending(operationId);
            }
            throw eventsUnavailable();
        } catch (RuntimeException unknownOutcome) {
            throw eventsUnavailable();
        } finally {
            EventsClient.NETWORK_ATTEMPTED.remove();
        }

        int updated = db.sql("UPDATE reservation SET status = 'CONFIRMED', reservation_id = :r "
                        + "WHERE operation_id = :op AND status = 'PENDING'")
                .param("r", confirmed.reservationId()).param("op", operationId)
                .update();
        if (updated == 0) {
            Row now = find(operationId).orElseThrow();
            if (now.status() == Status.CONFIRMED) {
                return now.toReservation(); // a concurrent duplicate confirmed it first
            }
            throw conflict("Operation expired, use a new operationId: " + operationId); // reconciler is releasing it
        }
        return new Reservation(confirmed.reservationId(), eventId, ticketId, customerId, Status.CONFIRMED);
    }

    private List<Row> findOperationOrLiveClashes(String eventId, String customerId, String ticketId, String operationId) {
        return db.sql("SELECT " + COLUMNS + " FROM reservation WHERE operation_id = :op "
                        + "UNION ALL "
                        + "SELECT " + COLUMNS + " FROM reservation "
                        + "WHERE event_id = :e AND customer_id = :c AND status IN ('PENDING', 'CONFIRMED', 'EXPIRING') "
                        + "UNION ALL "
                        + "SELECT " + COLUMNS + " FROM reservation "
                        + "WHERE event_id = :e AND ticket_id = :t AND status IN ('PENDING', 'CONFIRMED', 'EXPIRING')")
                .param("op", operationId).param("e", eventId).param("c", customerId).param("t", ticketId)
                .query(Row.class)
                .list();
    }

    private Optional<Row> find(String operationId) {
        return db.sql("SELECT " + COLUMNS + " FROM reservation WHERE operation_id = :op")
                .param("op", operationId)
                .query(Row.class)
                .optional();
    }

    private void deletePending(String operationId) {
        db.sql("DELETE FROM reservation WHERE operation_id = :op AND status = 'PENDING'")
                .param("op", operationId)
                .update();
    }

    private boolean isEventsCircuitOpen() {
        CircuitBreaker cb = circuitBreakers.circuitBreaker("events");
        CircuitBreaker.State state = cb.getState();
        if (state == CircuitBreaker.State.FORCED_OPEN) {
            return true;
        }
        return state == CircuitBreaker.State.OPEN
                && cb.getCircuitBreakerConfig().isAutomaticTransitionFromOpenToHalfOpenEnabled();
    }

    /** Conditional transition: exactly one concurrent caller wins. Leaving a live status frees the customer and ticket. */
    private boolean move(String operationId, Status from, Status to) {
        return db.sql("UPDATE reservation SET status = :to WHERE operation_id = :op AND status = :from")
                .param("to", to.name()).param("op", operationId).param("from", from.name())
                .update() == 1;
    }

    private static ApiException conflict(String message) {
        return new ApiException(HttpStatus.CONFLICT, message);
    }

    private static ApiException eventsUnavailable() {
        return new ApiException(HttpStatus.SERVICE_UNAVAILABLE, EVENTS_UNAVAILABLE_MSG);
    }
}
