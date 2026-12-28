package com.tickets;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.sun.net.httpserver.HttpServer;
import io.github.resilience4j.bulkhead.BulkheadRegistry;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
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
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.testcontainers.containers.PostgreSQLContainer;

/**
 * End-to-end wiring test exercising real Apache HttpClient 5 pooling, real Resilience4j AOP proxies
 * (@Retry + @CircuitBreaker + @Bulkhead), and real Postgres against an embedded HTTP server.
 */
@SpringBootTest(properties = {
        "resilience4j.bulkhead.instances.reservations.max-concurrent-calls=2",
        "resilience4j.bulkhead.instances.reservations.max-wait-duration=10ms",
        "resilience4j.bulkhead.instances.events.max-concurrent-calls=3",
        "resilience4j.bulkhead.instances.events.max-wait-duration=10ms",
        "resilience4j.circuitbreaker.instances.events.minimum-number-of-calls=6",
        "resilience4j.circuitbreaker.instances.events.failure-rate-threshold=50",
        "resilience4j.retry.instances.events.max-attempts=2",
        "resilience4j.retry.instances.events.wait-duration=10ms"
})
@AutoConfigureMockMvc
@Import(ResilienceWiringTest.Postgres.class)
class ResilienceWiringTest {

    @TestConfiguration(proxyBeanMethods = false)
    static class Postgres {
        @Bean
        @ServiceConnection
        PostgreSQLContainer<?> postgres() {
            return new PostgreSQLContainer<>("postgres:17-alpine");
        }
    }

    static HttpServer stubServer;
    static final AtomicBoolean eventsDown = new AtomicBoolean(false);
    static volatile CountDownLatch blockEvents;
    static final AtomicInteger eventsHits = new AtomicInteger();

    @BeforeAll
    static void startStub() throws IOException {
        stubServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        stubServer.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        stubServer.createContext("/api/v1/customers/", ex -> {
            String id = ex.getRequestURI().getPath().substring("/api/v1/customers/".length());
            byte[] body = ("{\"customerId\":\"%s\",\"name\":\"%s\",\"status\":\"ACTIVE\"}".formatted(id, id))
                    .getBytes(StandardCharsets.UTF_8);
            ex.getResponseHeaders().set("Content-Type", "application/json");
            ex.sendResponseHeaders(200, body.length);
            try (var out = ex.getResponseBody()) { out.write(body); }
        });
        stubServer.createContext("/api/v1/events/", ex -> {
            eventsHits.incrementAndGet();
            CountDownLatch gate = blockEvents;
            if (gate != null) {
                try { gate.await(); } catch (InterruptedException ignored) { }
            }
            if (eventsDown.get()) {
                byte[] err = "{\"status\":503,\"error\":\"Service Unavailable\",\"message\":\"down\"}"
                        .getBytes(StandardCharsets.UTF_8);
                ex.getResponseHeaders().set("Content-Type", "application/json");
                ex.sendResponseHeaders(503, err.length);
                try (var out = ex.getResponseBody()) { out.write(err); }
                return;
            }
            String reqBody = new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            String ticket = extract(reqBody, "ticketId");
            String customer = extract(reqBody, "customerId");
            String res = "{\"reservationId\":\"RES-%s\",\"eventId\":\"EVENT-001\",\"ticketId\":\"%s\",\"customerId\":\"%s\",\"status\":\"CONFIRMED\"}"
                    .formatted(ticket, ticket, customer);
            byte[] bytes = res.getBytes(StandardCharsets.UTF_8);
            ex.getResponseHeaders().set("Content-Type", "application/json");
            ex.sendResponseHeaders(201, bytes.length);
            try (var out = ex.getResponseBody()) { out.write(bytes); }
        });
        stubServer.start();
    }

    @AfterAll
    static void stopStub() {
        if (stubServer != null) {
            stubServer.stop(0);
        }
    }

    @DynamicPropertySource
    static void stubUrls(DynamicPropertyRegistry registry) {
        String base = "http://127.0.0.1:" + stubServer.getAddress().getPort();
        registry.add("clients.customers.url", () -> base);
        registry.add("clients.events.url", () -> base);
    }

    @Autowired ReservationService service;
    @Autowired JdbcClient db;
    @Autowired CircuitBreakerRegistry circuitBreakers;
    @Autowired BulkheadRegistry bulkheads;
    @Autowired MockMvc mvc;

    @BeforeEach
    void reset() {
        db.sql("DELETE FROM reservation").update();
        eventsDown.set(false);
        blockEvents = null;
        eventsHits.set(0);
        circuitBreakers.circuitBreaker("events").reset();
        circuitBreakers.circuitBreaker("customers").reset();
    }

    @Test
    void ingressBulkheadReturnsContractShaped503WhenSaturated() throws Exception {
        var bulkhead = bulkheads.bulkhead("reservations");
        // Occupy all 2 ingress permits
        assertThat(bulkhead.tryAcquirePermission()).isTrue();
        assertThat(bulkhead.tryAcquirePermission()).isTrue();
        try {
            mvc.perform(post("/api/v1/events/EVENT-001/reservations")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"customerId\":\"CUST-1\",\"ticketId\":\"TKT-1\",\"operationId\":\"op-shed\"}"))
                    .andExpect(status().isServiceUnavailable())
                    .andExpect(jsonPath("$.status").value(503))
                    .andExpect(jsonPath("$.error").value("Service Unavailable"))
                    .andExpect(jsonPath("$.message").value(
                            "Reservation not completed: service overloaded. Retrying with the same operationId is safe"));
        } finally {
            bulkhead.releasePermission();
            bulkhead.releasePermission();
        }
        assertThat(eventsHits.get()).isZero();
        int rows = db.sql("SELECT COUNT(*) FROM reservation").query(Integer.class).single();
        assertThat(rows).isZero();
    }

    @Test
    void bulkheadShedsExcessConcurrencyWithoutTrippingBreakerOrLockingTickets() throws Exception {
        var gate = new CountDownLatch(1);
        blockEvents = gate;

        var succeeded = new AtomicInteger();
        var rejected503 = new AtomicInteger();
        var unexpected = new ConcurrentLinkedQueue<Throwable>();
        var start = new CountDownLatch(1);

        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < 12; i++) {
                int id = i;
                pool.submit(() -> {
                    start.await();
                    try {
                        service.reserve("EVENT-001", "CUST-" + id, "TKT-" + id, "op-bh-" + id);
                        succeeded.incrementAndGet();
                    } catch (ApiException e) {
                        if (e.status == HttpStatus.SERVICE_UNAVAILABLE) {
                            rejected503.incrementAndGet();
                        } else {
                            unexpected.add(e);
                        }
                    } catch (Throwable t) {
                        unexpected.add(t);
                    }
                    return null;
                });
            }
            start.countDown();
            // Let 3 callers enter the bulkhead and the other 9 hit BulkheadFullException after 10ms wait
            Thread.sleep(150);
            gate.countDown();
        }

        assertThat(unexpected).isEmpty();
        assertThat(succeeded.get()).isEqualTo(3);
        assertThat(rejected503.get()).isEqualTo(9);
        // BulkheadFullException must NOT trip the circuit breaker
        assertThat(circuitBreakers.circuitBreaker("events").getState()).isEqualTo(CircuitBreaker.State.CLOSED);
        // Only the 3 confirmed rows exist; the 9 bulkhead-rejected calls left ZERO PENDING rows behind
        int pending = db.sql("SELECT COUNT(*) FROM reservation WHERE status = 'PENDING'").query(Integer.class).single();
        assertThat(pending).isZero();
    }

    @Test
    void realHttpOutageTripsBreakerAndSubsequentRequestsFastFailWithoutLockingTickets() {
        eventsDown.set(true);

        // First 3 requests x 2 attempts = 6 failing calls -> trips the events circuit breaker OPEN
        for (int i = 0; i < 3; i++) {
            int n = i;
            assertThatThrownBy(() -> service.reserve("EVENT-001", "CUST-" + n, "TKT-" + n, "op-fail-" + n))
                    .isInstanceOfSatisfying(ApiException.class, e -> assertThat(e.status).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE));
        }

        assertThat(circuitBreakers.circuitBreaker("events").getState()).isEqualTo(CircuitBreaker.State.OPEN);
        int hitsWhenOpened = eventsHits.get();
        int pendingWhenOpened = db.sql("SELECT COUNT(*) FROM reservation WHERE status = 'PENDING'").query(Integer.class).single();
        assertThat(pendingWhenOpened).isEqualTo(3); // the 3 requests that actually touched the network

        // Next 20 requests fast-fail without touching the network OR adding PENDING rows
        for (int i = 10; i < 30; i++) {
            int n = i;
            assertThatThrownBy(() -> service.reserve("EVENT-001", "CUST-" + n, "TKT-" + n, "op-fast-" + n))
                    .isInstanceOfSatisfying(ApiException.class, e -> assertThat(e.status).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE));
        }

        assertThat(eventsHits.get()).isEqualTo(hitsWhenOpened);
        int pendingAfter = db.sql("SELECT COUNT(*) FROM reservation WHERE status = 'PENDING'").query(Integer.class).single();
        assertThat(pendingAfter).isEqualTo(3);
    }

    @Test
    void retryAttemptFollowedByOpenBreakerPreservesPendingRow() {
        eventsDown.set(true);
        // Prime 5 failed calls (min-calls=6): the next single network attempt will open the breaker
        // between retry attempt 1 and retry attempt 2, so retry attempt 2 throws CallNotPermittedException.
        var cb = circuitBreakers.circuitBreaker("events");
        for (int i = 0; i < 5; i++) {
            cb.onError(1, java.util.concurrent.TimeUnit.MILLISECONDS, new RuntimeException("primed"));
        }
        assertThat(cb.getState()).isEqualTo(CircuitBreaker.State.CLOSED);

        assertThatThrownBy(() -> service.reserve("EVENT-001", "CUST-EDGE", "TKT-EDGE", "op-edge"))
                .isInstanceOfSatisfying(ApiException.class, e -> assertThat(e.status).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE));

        // Attempt 1 actually hit the stub server (1 hit), tripping CB -> OPEN, and attempt 2 threw CallNotPermittedException.
        assertThat(eventsHits.get()).isEqualTo(1);
        assertThat(cb.getState()).isEqualTo(CircuitBreaker.State.OPEN);
        // Because attempt 1 reached the network, op-edge MUST stay PENDING (never deleted!).
        String status = db.sql("SELECT status FROM reservation WHERE operation_id = 'op-edge'")
                .query(String.class).single();
        assertThat(status).isEqualTo("PENDING");
    }

    private static String extract(String json, String key) {
        int i = json.indexOf("\"" + key + "\":\"");
        int start = i + key.length() + 4;
        return json.substring(start, json.indexOf('"', start));
    }
}
