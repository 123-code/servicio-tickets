package com.tickets;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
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
    @MockitoBean CustomerClient customers;
    @MockitoBean EventsClient events;

    FakeProvider provider;

    @BeforeEach
    void setUp() {
        db.sql("DELETE FROM reservation").update();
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

    private int confirmedCount() {
        return db.sql("SELECT COUNT(*) FROM reservation WHERE status = 'CONFIRMED'").query(Integer.class).single();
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
