package com.tickets;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import io.github.resilience4j.bulkhead.Bulkhead;
import io.github.resilience4j.bulkhead.BulkheadFullException;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.web.client.ResourceAccessException;
import org.testcontainers.containers.PostgreSQLContainer;

/** Runs against a real, throwaway Postgres (Testcontainers), so the unique indexes under test are the real ones. */
@SpringBootTest
@AutoConfigureMockMvc
@Import(ReservationServiceTest.Postgres.class)
class ReservationServiceTest {

    @TestConfiguration(proxyBeanMethods = false)
    static class Postgres {
        @Bean
        @ServiceConnection
        PostgreSQLContainer<?> postgres() {
            return new PostgreSQLContainer<>("postgres:17-alpine");
        }
    }

    static final String EVENT = "EVENT-001";

    @Autowired ReservationService service;
    @Autowired JdbcClient db;
    @Autowired MockMvc mvc;
    @Autowired CircuitBreakerRegistry circuitBreakers;
    @MockitoBean CustomerClient customers;
    @MockitoBean EventsClient events;

    FakeProvider provider;

    @BeforeEach
    void setUp() {
        db.sql("DELETE FROM reservation").update();
        service.clearAvailabilityCache();
        circuitBreakers.circuitBreaker("events").reset();
        circuitBreakers.circuitBreaker("customers").reset();
        provider = new FakeProvider();
        when(customers.get(anyString())).thenAnswer(inv -> {
            String id = inv.getArgument(0);
            return new CustomerClient.Customer(id, id, id.startsWith("CUST-BLOCKED") ? "BLOCKED" : "ACTIVE");
        });
        when(events.reserve(anyString(), anyString(), anyString(), anyString()))
                .thenAnswer(inv -> provider.reserve(inv.getArgument(1), inv.getArgument(2), inv.getArgument(3)));
        doAnswer(inv -> { provider.cancel(inv.getArgument(1)); return null; }).when(events).cancel(anyString(), anyString());
    }

    @Test
    void fiveHundredCustomersRaceForOneHundredTickets() throws Exception {
        var won = new ConcurrentLinkedQueue<ReservationService.Reservation>();
        race(500, i -> won.add(service.reserve(EVENT, "CUST-" + i, ticket(i % 100), "op-" + i)));

        assertThat(won).hasSize(100);
        assertThat(won.stream().map(ReservationService.Reservation::ticketId).distinct()).hasSize(100);
        assertThat(provider.ticketOwner).hasSize(100);
        assertThat(confirmedCount()).isEqualTo(100);
    }

    @Test
    void customerCannotHoldTwoTicketsForTheSameEventEvenConcurrently() throws Exception {
        var won = new ConcurrentLinkedQueue<ReservationService.Reservation>();
        race(50, i -> won.add(service.reserve(EVENT, "CUST-1", ticket(i), "op-" + i)));

        assertThat(won).hasSize(1);
        assertThat(provider.ticketOwner).hasSize(1);
    }

    @Test
    void repeatedRequestNeverCreatesAdditionalReservations() throws Exception {
        var won = new ConcurrentLinkedQueue<ReservationService.Reservation>();
        race(20, i -> won.add(service.reserve(EVENT, "CUST-1", ticket(1), "same-op")));
        var again = service.reserve(EVENT, "CUST-1", ticket(1), "same-op");

        assertThat(won).isNotEmpty().allMatch(r -> r.reservationId().equals(again.reservationId()));
        assertThat(provider.ticketOwner).hasSize(1);
        assertThatThrownBy(() -> service.reserve(EVENT, "CUST-1", ticket(2), "same-op"))
                .hasMessage("operationId already used for a different request: same-op");
    }

    @Test
    void disabledCustomerIsRejectedWithoutTouchingInventory() {
        assertThatThrownBy(() -> service.reserve(EVENT, "CUST-BLOCKED", ticket(1), "op"))
                .isInstanceOfSatisfying(ApiException.class, e -> assertThat(e.status).isEqualTo(HttpStatus.UNPROCESSABLE_ENTITY));
        verify(events, never()).reserve(anyString(), anyString(), anyString(), anyString());
    }

    @Test
    void customerServiceDownFailsClosed() {
        when(customers.get(anyString())).thenThrow(new ResourceAccessException("down"));
        assertThatThrownBy(() -> service.reserve(EVENT, "CUST-1", ticket(1), "op"))
                .isInstanceOfSatisfying(ApiException.class, e -> assertThat(e.status).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE));
        verify(events, never()).reserve(anyString(), anyString(), anyString(), anyString());
    }

    @Test
    void ticketTakenByAnotherChannelMidRequestIsNotConfirmed() {
        provider.reserve("CUST-OTHER-CHANNEL", ticket(1), "their-op");

        assertThatThrownBy(() -> service.reserve(EVENT, "CUST-1", ticket(1), "op"))
                .hasMessage("Ticket already reserved: " + ticket(1));
        assertThat(confirmedCount()).isZero();
        assertThat(service.reserve(EVENT, "CUST-1", ticket(2), "op2").status()).isEqualTo(ReservationService.Status.CONFIRMED);
    }

    @Test
    void lostResponseThenRetryWithSameOperationIdYieldsExactlyOneReservation() {
        provider.loseNextResponse = true; // provider reserves, but we never hear back

        assertThatThrownBy(() -> service.reserve(EVENT, "CUST-1", ticket(1), "op"))
                .isInstanceOfSatisfying(ApiException.class, e -> assertThat(e.status).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE));
        assertThat(confirmedCount()).isZero();

        var retried = service.reserve(EVENT, "CUST-1", ticket(1), "op");
        assertThat(retried.reservationId()).isEqualTo(provider.byOperation.get("op"));
        assertThat(provider.ticketOwner).hasSize(1);
    }

    @Test
    void abandonedUnknownOutcomeIsReleasedByReconciler() {
        provider.loseNextResponse = true;
        assertThatThrownBy(() -> service.reserve(EVENT, "CUST-1", ticket(1), "op"));
        db.sql("UPDATE reservation SET created_at = created_at - INTERVAL '5 minutes'").update();

        service.releaseAbandoned();

        assertThat(provider.ticketOwner).isEmpty();
        assertThatThrownBy(() -> service.reserve(EVENT, "CUST-1", ticket(1), "op")).hasMessageContaining("expired");
        assertThat(service.reserve(EVENT, "CUST-1", ticket(1), "op2").status()).isEqualTo(ReservationService.Status.CONFIRMED);
    }

    @Test
    void cancelFreesTheTicketAndRepeatingItHasNoFurtherEffects() {
        var r = service.reserve(EVENT, "CUST-1", ticket(1), "op");

        service.cancel(EVENT, r.reservationId());
        service.cancel(EVENT, r.reservationId());

        verify(events, times(1)).cancel(EVENT, r.reservationId());
        assertThat(provider.ticketOwner).isEmpty();
        assertThat(service.reserve(EVENT, "CUST-2", ticket(1), "op2").status()).isEqualTo(ReservationService.Status.CONFIRMED);
        assertThat(service.reserve(EVENT, "CUST-1", ticket(3), "op3").status()).isEqualTo(ReservationService.Status.CONFIRMED);
        assertThatThrownBy(() -> service.cancel(EVENT, "RES-nope")).hasMessage("Reservation not found: RES-nope");
    }

    @Test
    void cancelDuringOutageLeavesReservationActiveEverywhere() {
        var r = service.reserve(EVENT, "CUST-1", ticket(1), "op");
        doAnswer(inv -> { throw new ResourceAccessException("down"); }).when(events).cancel(anyString(), anyString());

        assertThatThrownBy(() -> service.cancel(EVENT, r.reservationId()))
                .isInstanceOfSatisfying(ApiException.class, e -> assertThat(e.status).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE));
        assertThat(confirmedCount()).isEqualTo(1);
        assertThat(provider.ticketOwner).containsKey(ticket(1));
    }

    @Test
    void validationErrorsFollowTheContract() throws Exception {
        mvc.perform(post("/api/v1/events/EVENT-001/reservations").contentType(MediaType.APPLICATION_JSON).content("{}"))
                .andExpect(status().isBadRequest())
                .andExpect(content().json("""
                        {"status":400,"error":"Bad Request",
                         "message":"customerId: must not be blank; operationId: must not be blank; ticketId: must not be blank"}"""));
    }

    @Test
    void localClashesShortCircuitBeforeCallingCustomerOrEventServices() throws Exception {
        service.reserve(EVENT, "CUST-1", ticket(1), "op-winner");
        clearInvocations(customers, events);

        // 50 concurrent stampede losers aiming at an already-taken seat
        var conflicts = new AtomicInteger();
        race(50, i -> {
            try {
                service.reserve(EVENT, "CUST-LOSER-" + i, ticket(1), "op-loser-" + i);
            } catch (ApiException e) {
                assertThat(e.status).isEqualTo(HttpStatus.CONFLICT);
                assertThat(e.getMessage()).isEqualTo("Ticket already reserved: " + ticket(1));
                conflicts.incrementAndGet();
            }
        });
        assertThat(conflicts.get()).isEqualTo(50);

        // Same customer trying a different free seat also fast-fails locally
        assertThatThrownBy(() -> service.reserve(EVENT, "CUST-1", ticket(2), "op-second-seat"))
                .isInstanceOfSatisfying(ApiException.class, e -> assertThat(e.status).isEqualTo(HttpStatus.CONFLICT))
                .hasMessage("Customer already has reservation for event");

        verify(customers, never()).get(anyString());
        verify(events, never()).reserve(anyString(), anyString(), anyString(), anyString());
    }

    @Test
    void openBreakerAndFullBulkheadDoNotLockNewTicketsInPendingButPreservePriorPending() {
        // 1. Real lost response creates a genuine PENDING row that MUST be preserved
        provider.loseNextResponse = true;
        assertThatThrownBy(() -> service.reserve(EVENT, "CUST-1", ticket(1), "op-timeout"))
                .isInstanceOfSatisfying(ApiException.class, e -> assertThat(e.status).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE));
        assertThat(rowCount()).isEqualTo(1);

        // 2. When the events circuit breaker is OPEN, brand-new requests fast-fail without calling Customer Service or locking rows
        clearInvocations(customers, events);
        var eventsBreaker = circuitBreakers.circuitBreaker("events");
        eventsBreaker.transitionToOpenState();

        assertThatThrownBy(() -> service.reserve(EVENT, "CUST-2", ticket(2), "op-while-open"))
                .isInstanceOfSatisfying(ApiException.class, e -> assertThat(e.status).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE));
        verify(customers, never()).get("CUST-2");
        assertThat(rowCount()).isEqualTo(1); // only op-timeout exists; ticket(2) is NOT locked

        // 3. Mid-flight CallNotPermittedException or BulkheadFullException after claim() deletes newly-claimed PENDING immediately
        eventsBreaker.reset();
        doThrow(CallNotPermittedException.createCallNotPermittedException(eventsBreaker))
                .when(events).reserve(EVENT, "CUST-3", ticket(3), "op-halfopen-reject");
        assertThatThrownBy(() -> service.reserve(EVENT, "CUST-3", ticket(3), "op-halfopen-reject"))
                .isInstanceOfSatisfying(ApiException.class, e -> assertThat(e.status).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE));

        doThrow(BulkheadFullException.createBulkheadFullException(Bulkhead.ofDefaults("events")))
                .when(events).reserve(EVENT, "CUST-4", ticket(4), "op-bulkhead-full");
        assertThatThrownBy(() -> service.reserve(EVENT, "CUST-4", ticket(4), "op-bulkhead-full"))
                .isInstanceOfSatisfying(ApiException.class, e -> assertThat(e.status).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE));

        assertThat(rowCount()).isEqualTo(1); // neither op-halfopen-reject nor op-bulkhead-full locked a ticket

        // Another customer can immediately reserve ticket(3) and ticket(4) without waiting 2 minutes
        assertThat(service.reserve(EVENT, "CUST-5", ticket(3), "op-ok-3").status()).isEqualTo(ReservationService.Status.CONFIRMED);
        assertThat(service.reserve(EVENT, "CUST-6", ticket(4), "op-ok-4").status()).isEqualTo(ReservationService.Status.CONFIRMED);

        // 4. Retrying the prior PENDING row while CallNotPermittedException fires MUST keep it PENDING
        doThrow(CallNotPermittedException.createCallNotPermittedException(eventsBreaker))
                .when(events).reserve(EVENT, "CUST-1", ticket(1), "op-timeout");
        assertThatThrownBy(() -> service.reserve(EVENT, "CUST-1", ticket(1), "op-timeout"))
                .isInstanceOfSatisfying(ApiException.class, e -> assertThat(e.status).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE));

        String statusAfter = db.sql("SELECT status FROM reservation WHERE operation_id = 'op-timeout'")
                .query(String.class).single();
        assertThat(statusAfter).isEqualTo("PENDING");

        // Once recovered, retrying op-timeout recovers the exact original reservation
        doAnswer(inv -> provider.reserve("CUST-1", ticket(1), "op-timeout"))
                .when(events).reserve(EVENT, "CUST-1", ticket(1), "op-timeout");
        var recovered = service.reserve(EVENT, "CUST-1", ticket(1), "op-timeout");
        assertThat(recovered.reservationId()).isEqualTo(provider.byOperation.get("op-timeout"));
    }

    @Test
    void availabilityCoalescesConcurrentRequestsCachesWithinTtlAndDegradesToStale() throws Exception {
        byte[] payload = "{\"eventId\":\"EVENT-001\",\"availableTickets\":42}".getBytes(StandardCharsets.UTF_8);
        var downstreamCalls = new AtomicInteger();
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);

        when(events.availability(EVENT)).thenAnswer(inv -> {
            downstreamCalls.incrementAndGet();
            entered.countDown();
            release.await();
            return payload;
        });

        var responses = new ConcurrentLinkedQueue<byte[]>();
        var start = new CountDownLatch(1);
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < 100; i++) {
                pool.submit(() -> {
                    start.await();
                    responses.add(service.availability(EVENT));
                    return null;
                });
            }
            start.countDown();
            entered.await();
            Thread.sleep(50); // let remaining virtual threads coalesce on the single in-flight future
            release.countDown();
        }

        assertThat(downstreamCalls.get()).isEqualTo(1);
        assertThat(responses).hasSize(100).allSatisfy(b -> assertThat(b).isEqualTo(payload));

        // Served directly from MockMvc with untouched JSON bytes and no additional downstream call within TTL
        mvc.perform(get("/api/v1/events/EVENT-001/availability"))
                .andExpect(status().isOk())
                .andExpect(content().contentType(MediaType.APPLICATION_JSON))
                .andExpect(content().bytes(payload));
        assertThat(downstreamCalls.get()).isEqualTo(1);

        // Standalone cache unit verification: stale fallback on outage, 404 eviction, bounded max events
        var cache = new ReservationService.AvailabilityCache(Duration.ZERO, 3);
        assertThat(cache.get("E1", () -> "{\"ok\":1}".getBytes(StandardCharsets.UTF_8)))
                .isEqualTo("{\"ok\":1}".getBytes(StandardCharsets.UTF_8));
        assertThat(cache.get("E1", () -> { throw new ResourceAccessException("down"); }))
                .isEqualTo("{\"ok\":1}".getBytes(StandardCharsets.UTF_8));
        assertThatThrownBy(() -> cache.get("E1", () -> { throw new ApiException(HttpStatus.NOT_FOUND, "Event not found"); }))
                .isInstanceOfSatisfying(ApiException.class, e -> assertThat(e.status).isEqualTo(HttpStatus.NOT_FOUND));
        assertThat(cache.size()).isZero();

        for (int i = 0; i < 10; i++) {
            int n = i;
            cache.get("EV-" + n, () -> ("{\"n\":" + n + "}").getBytes(StandardCharsets.UTF_8));
        }
        assertThat(cache.size()).isLessThanOrEqualTo(3);
    }

    @Test
    void reconcilerDrainsBacklogInBatchesConcurrentlyWithoutDuplicateWorkAcrossReplicas() throws Exception {
        int totalAbandoned = 450; // > 2 batches of default size 200
        OffsetDateTime old = OffsetDateTime.now().minusMinutes(5);
        for (int i = 0; i < totalAbandoned; i++) {
            String op = "abandoned-" + i;
            String cust = "CUST-" + i;
            String tkt = "TKT-" + i;
            provider.reserve(cust, tkt, op);
            db.sql("INSERT INTO reservation (operation_id, event_id, customer_id, ticket_id, status, created_at) "
                            + "VALUES (:op, :e, :c, :t, 'PENDING', :at)")
                    .param("op", op).param("e", EVENT).param("c", cust).param("t", tkt).param("at", old)
                    .update();
        }

        var cancelCounts = new ConcurrentHashMap<String, AtomicInteger>();
        doAnswer(inv -> {
            String rid = inv.getArgument(1);
            cancelCounts.computeIfAbsent(rid, k -> new AtomicInteger()).incrementAndGet();
            provider.cancel(rid);
            return null;
        }).when(events).cancel(anyString(), anyString());

        // Simulate 2 replicas executing releaseAbandoned() simultaneously
        race(2, i -> service.releaseAbandoned());

        int expired = db.sql("SELECT COUNT(*) FROM reservation WHERE status = 'EXPIRED' AND lease_until IS NULL")
                .query(Integer.class).single();
        assertThat(expired).isEqualTo(totalAbandoned);
        assertThat(provider.ticketOwner).isEmpty();
        assertThat(cancelCounts).hasSize(totalAbandoned);
        assertThat(cancelCounts.values()).allSatisfy(c -> assertThat(c.get()).isEqualTo(1));
    }

    @Test
    void reconcilerRespectsActiveLeaseAndReclaimsExpiredLease() {
        OffsetDateTime now = OffsetDateTime.now();
        // Active lease owned by another replica: must NOT be touched
        db.sql("INSERT INTO reservation (operation_id, event_id, customer_id, ticket_id, status, created_at, lease_until) "
                        + "VALUES ('op-active-lease', :e, 'CUST-A', 'TKT-A', 'EXPIRING', :at, :lease)")
                .param("e", EVENT).param("at", now.minusMinutes(5)).param("lease", now.plusMinutes(5))
                .update();
        // Expired lease from a crashed replica: MUST be reclaimed and expired
        provider.reserve("CUST-B", "TKT-B", "op-stale-lease");
        db.sql("INSERT INTO reservation (operation_id, event_id, customer_id, ticket_id, status, created_at, lease_until) "
                        + "VALUES ('op-stale-lease', :e, 'CUST-B', 'TKT-B', 'EXPIRING', :at, :lease)")
                .param("e", EVENT).param("at", now.minusMinutes(5)).param("lease", now.minusMinutes(1))
                .update();

        service.releaseAbandoned();

        String activeStatus = db.sql("SELECT status FROM reservation WHERE operation_id = 'op-active-lease'")
                .query(String.class).single();
        String staleStatus = db.sql("SELECT status FROM reservation WHERE operation_id = 'op-stale-lease'")
                .query(String.class).single();
        assertThat(activeStatus).isEqualTo("EXPIRING");
        assertThat(staleStatus).isEqualTo("EXPIRED");
        assertThat(provider.ticketOwner).doesNotContainKey("TKT-B");
    }

    private int confirmedCount() {
        return db.sql("SELECT COUNT(*) FROM reservation WHERE status = 'CONFIRMED'").query(Integer.class).single();
    }

    private int rowCount() {
        return db.sql("SELECT COUNT(*) FROM reservation").query(Integer.class).single();
    }

    private static String ticket(int n) {
        return "TKT-%03d".formatted(n + 1);
    }

    /** The provider's shared inventory: one owner per ticket, one ticket per customer, idempotent on operationId. */
    static class FakeProvider {
        final Map<String, String> ticketOwner = new HashMap<>();
        final Map<String, String> byOperation = new ConcurrentHashMap<>();
        final Map<String, String> ticketOfReservation = new HashMap<>();
        volatile boolean loseNextResponse;

        synchronized EventsClient.Reservation reserve(String customer, String ticket, String op) {
            String id = byOperation.get(op);
            if (id == null) {
                if (ticketOwner.containsKey(ticket)) throw new ApiException(HttpStatus.CONFLICT, "Ticket already reserved: " + ticket);
                if (ticketOwner.containsValue(customer)) throw new ApiException(HttpStatus.CONFLICT, "Customer already has reservation for event");
                id = "RES-" + UUID.randomUUID().toString().substring(0, 8);
                ticketOwner.put(ticket, customer);
                ticketOfReservation.put(id, ticket);
                byOperation.put(op, id);
            }
            if (loseNextResponse) {
                loseNextResponse = false;
                throw new ResourceAccessException("read timed out");
            }
            return new EventsClient.Reservation(id, EVENT, ticket, customer, "CONFIRMED");
        }

        synchronized void cancel(String reservationId) {
            String ticket = ticketOfReservation.get(reservationId);
            if (ticket == null) throw new ApiException(HttpStatus.NOT_FOUND, "Reservation not found: " + reservationId);
            ticketOwner.remove(ticket);
        }
    }

    interface Task { void run(int i) throws Exception; }

    /** Releases n virtual threads at the same instant; ApiExceptions are the expected losers. */
    private static void race(int n, Task task) throws InterruptedException {
        var start = new CountDownLatch(1);
        var errors = new ConcurrentLinkedQueue<Throwable>();
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < n; i++) {
                int id = i;
                pool.submit(() -> {
                    start.await();
                    try { task.run(id); } catch (ApiException expected) { } catch (Throwable t) { errors.add(t); }
                    return null;
                });
            }
            start.countDown();
        }
        assertThat(errors).as("unexpected errors").isEmpty();
    }
}
