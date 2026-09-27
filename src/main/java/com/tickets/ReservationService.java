package com.tickets;

import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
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
 *   PENDING   -> (deleted)   provider said a definitive no (409/404): nothing was reserved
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

    private static final Logger log = LoggerFactory.getLogger(ReservationService.class);
    // Far beyond any client retry after a 503; only truly abandoned attempts get released.
    private static final Duration ABANDONED_AFTER = Duration.ofMinutes(2);
    private static final String COLUMNS = "operation_id, event_id, customer_id, ticket_id, status, reservation_id";

    private final JdbcClient db;
    private final CustomerClient customers;
    private final EventsClient events;
    // ponytail: one entry per event, unbounded; fine for a handful of events, use a TTL cache if there are thousands
    private final Map<String, Map<String, Object>> lastKnownAvailability = new ConcurrentHashMap<>();

    ReservationService(JdbcClient db, CustomerClient customers, EventsClient events) {
        this.db = db;
        this.customers = customers;
        this.events = events;
    }

    Map<String, Object> availability(String eventId) {
        try {
            Map<String, Object> fresh = events.availability(eventId);
            lastKnownAvailability.put(eventId, fresh);
            return fresh;
        } catch (ApiException e) {
            throw e;
        } catch (RuntimeException e) {
            // Availability is advisory by contract, so a slightly stale answer beats an error. Reservations never use it.
            Map<String, Object> stale = lastKnownAvailability.get(eventId);
            if (stale == null) {
                throw new ApiException(HttpStatus.SERVICE_UNAVAILABLE, "Event service unavailable");
            }
            return stale;
        }
    }

    Reservation reserve(String eventId, String customerId, String ticketId, String operationId) {
        Optional<Row> previous = find(operationId);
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
        }

        requireEnabled(customerId);
        if (previous.isEmpty()) {
            claim(eventId, customerId, ticketId, operationId);
        }
        return confirmWithProvider(eventId, customerId, ticketId, operationId);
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

    /** Releases tickets held for attempts whose outcome was never learned (timeout, crash) and never retried. */
    @Scheduled(fixedDelay = 30_000)
    void releaseAbandoned() {
        List<Row> rows = db.sql("SELECT " + COLUMNS + " FROM reservation "
                        + "WHERE (status = 'PENDING' AND created_at < :cutoff) OR status = 'EXPIRING'")
                .param("cutoff", OffsetDateTime.now().minus(ABANDONED_AFTER))
                .query(Row.class)
                .list();
        for (Row row : rows) {
            if (row.status() == Status.PENDING && !move(row.operationId(), Status.PENDING, Status.EXPIRING)) {
                continue; // a client retry got there first
            }
            try {
                // Replaying the operationId returns the provider's reservation if one exists; then we give it back.
                var held = events.reserve(row.eventId(), row.customerId(), row.ticketId(), row.operationId());
                events.cancel(row.eventId(), held.reservationId());
            } catch (ApiException nothingHeld) {
                // 404/409: the provider holds nothing for this operation
            } catch (RuntimeException unavailable) {
                continue; // stays EXPIRING, next run tries again
            }
            move(row.operationId(), Status.EXPIRING, Status.EXPIRED);
        }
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
            List<Row> clashes = db.sql("SELECT " + COLUMNS + " FROM reservation WHERE operation_id = :op "
                            + "OR (event_id = :e AND status IN ('PENDING', 'CONFIRMED', 'EXPIRING') "
                            + "AND (customer_id = :c OR ticket_id = :t))")
                    .param("op", operationId).param("e", eventId).param("c", customerId).param("t", ticketId)
                    .query(Row.class)
                    .list();
            if (clashes.stream().anyMatch(r -> r.operationId().equals(operationId))) {
                throw conflict("Operation already in progress: " + operationId);
            }
            if (clashes.stream().anyMatch(r -> r.customerId().equals(customerId))) {
                throw conflict("Customer already has reservation for event");
            }
            throw conflict("Ticket already reserved: " + ticketId);
        }
    }

    private Reservation confirmWithProvider(String eventId, String customerId, String ticketId, String operationId) {
        EventsClient.Reservation confirmed;
        try {
            confirmed = events.reserve(eventId, customerId, ticketId, operationId);
        } catch (ApiException rejected) {
            // Definitive no (sold on another channel, unknown ticket...): nothing is held, forget the attempt.
            db.sql("DELETE FROM reservation WHERE operation_id = :op AND status = 'PENDING'").param("op", operationId).update();
            throw rejected;
        } catch (RuntimeException unknownOutcome) {
            throw new ApiException(HttpStatus.SERVICE_UNAVAILABLE,
                    "Reservation not completed: event service unavailable. Retrying with the same operationId is safe");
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

    private Optional<Row> find(String operationId) {
        return db.sql("SELECT " + COLUMNS + " FROM reservation WHERE operation_id = :op")
                .param("op", operationId)
                .query(Row.class)
                .optional();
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
}
