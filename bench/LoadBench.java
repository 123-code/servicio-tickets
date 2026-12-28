import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Arrays;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;

/**
 * Zero-dependency Java 25 virtual-thread stress & scalability benchmark for ticket-service.
 *
 * Usage (with Postgres, mocks/Downstream.java on :9090, and ticket-service on :8080):
 *   java bench/LoadBench.java
 *
 * Optional env vars:
 *   SERVICE_URL=http://localhost:8080
 *   MOCK_URL=http://localhost:9090
 */
public class LoadBench {

    static final String SERVICE = System.getenv().getOrDefault("SERVICE_URL", "http://localhost:8080");
    static final String MOCK = System.getenv().getOrDefault("MOCK_URL", "http://localhost:9090");

    static final HttpClient HTTP = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(5))
            .version(HttpClient.Version.HTTP_1_1)
            .build();

    record Result(
            String name,
            int totalRequests,
            int concurrency,
            double elapsedSec,
            double rps,
            Map<Integer, Integer> statusCounts,
            int transportErrors,
            double p50Ms,
            double p95Ms,
            double p99Ms,
            double maxMs,
            String downstreamStats) {}

    public static void main(String[] args) throws Exception {
        System.out.println("=== ticket-service Scalability & Resilience Benchmark ===");
        System.out.printf("Target: %s | Mock: %s%n%n", SERVICE, MOCK);

        // Warmup JVM & JIT
        resetMock(500, 1000, 0);
        runReserve("warmup", 400, 64, 500, "warm");

        // 1. High-Contention Stampede: 15,000 buyers racing across 500 concurrent virtual threads for 500 seats
        System.out.println("--- Scenario 1: High-Contention Ticket Drop Stampede (15,000 buyers -> 500 seats, 500 concurrent) ---");
        resetMock(500, 20000, 0);
        Result s1 = runReserve("stampede-15k-for-500", 15_000, 500, 500, "s1");
        printResult(s1);
        assertEqual("Scenario 1: exactly 500 confirmed (no double booking)", 500, s1.statusCounts.getOrDefault(201, 0));
        assertEqual("Scenario 1: zero 500 internal errors", 0, s1.statusCounts.getOrDefault(500, 0));
        assertEqual("Scenario 1: zero transport errors", 0, s1.transportErrors);

        // 2. Wide-Inventory Write Throughput Ramp (each buyer targets a distinct seat; tests pure write scaling)
        System.out.println("\n--- Scenario 2: Wide-Inventory Concurrency Ramp (distinct tickets per buyer, DB + 2 downstreams) ---");
        int[] rampConcurrencies = {50, 200, 500, 1000};
        for (int c : rampConcurrencies) {
            int reqs = 4000;
            resetMock(reqs, reqs, 0);
            Result r = runReserve("wide-write-c" + c, reqs, c, reqs, "ramp" + c);
            printResult(r);
            assertEqual("Wide c=" + c + " zero 500 errors", 0, r.statusCounts.getOrDefault(500, 0));
        }

        // 3. Availability Thundering Herd: 10,000 concurrent GET /availability on a 10,000-ticket (~110 KB) payload
        System.out.println("\n--- Scenario 3: Availability Thundering Herd (10,000 GETs, 1,000 concurrent, 10,000-seat payload) ---");
        resetMock(10_000, 100, 0);
        Result s3 = runAvailability("availability-herd-10k", 10_000, 1000);
        printResult(s3);
        assertEqual("Scenario 3: all 10,000 succeeded with 200", 10_000, s3.statusCounts.getOrDefault(200, 0));
        assertEqual("Scenario 3: zero transport errors", 0, s3.transportErrors);

        // 4. Downstream Outage Storm: events=down, 5,000 concurrent buyers -> breaker opens & fast-fails without locking seats
        System.out.println("\n--- Scenario 4: Downstream Outage Storm (events=down, 5,000 requests, 500 concurrent) ---");
        resetMock(5000, 10000, 0);
        postNoBody(MOCK + "/__mode/events?set=down");
        Result s4 = runReserve("outage-storm-5k", 5_000, 500, 5000, "outage");
        printResult(s4);
        String cbState = getBody(SERVICE + "/actuator/circuitbreakers");
        System.out.println("Circuit breakers: " + cbState);
        assertEqual("Scenario 4: all 5,000 got clean 503", 5_000, s4.statusCounts.getOrDefault(503, 0));
        assertEqual("Scenario 4: zero 500 errors", 0, s4.statusCounts.getOrDefault(500, 0));
        String pendingCmd = System.getenv("COUNT_PENDING_CMD");
        if (pendingCmd != null && !pendingCmd.isBlank()) {
            Process p = new ProcessBuilder("bash", "-c", pendingCmd).inheritIO().start();
            p.waitFor();
        }
        postNoBody(MOCK + "/__mode/events?set=up");

        // 5. Realistic Downstream Latency (20ms downstream RTT) + Bulkhead Saturation Test (2,000 concurrent > 400 bulkhead)
        System.out.println("\n--- Scenario 5: 20ms Downstream Latency + Extreme Burst (2,000 concurrent > 400 bulkhead) ---");
        resetMock(5000, 10000, 20);
        // Wait for circuit breaker wait-duration-in-open-state (10s) to recover to HALF_OPEN/CLOSED
        System.out.println("Waiting 11s for events circuit breaker to transition out of OPEN...");
        Thread.sleep(11_000);
        // Send 10 warm probe calls on disjoint IDs so HALF_OPEN -> CLOSED cleanly before the burst
        for (int i = 1; i <= 10; i++) {
            sendReserve("CUST-%03d".formatted(9000 + i), "TKT-%03d".formatted(4900 + i), "recover-" + i);
        }
        Result s5 = runReserve("latency-20ms-c2000", 4_000, 2000, 4000, "lat");
        printResult(s5);
        System.out.println("Circuit breakers after bulkhead burst: " + getBody(SERVICE + "/actuator/circuitbreakers"));
        assertEqual("Scenario 5: zero 500 errors under 2000-way burst", 0, s5.statusCounts.getOrDefault(500, 0));
        assertEqual("Scenario 5: zero transport errors", 0, s5.transportErrors);

        System.out.println("\nALL BENCHMARK INVARIANTS PASSED!");
    }

    static Result runReserve(String name, int totalRequests, int concurrency, int ticketSpace, String opPrefix) throws Exception {
        long[] latenciesNs = new long[totalRequests];
        var statuses = new ConcurrentHashMap<Integer, LongAdder>();
        var transportErrors = new AtomicInteger();
        var sem = new Semaphore(concurrency);
        var startGate = new CountDownLatch(1);
        long t0 = System.nanoTime();

        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < totalRequests; i++) {
                final int idx = i;
                pool.submit(() -> {
                    try {
                        startGate.await();
                        sem.acquire();
                        try {
                            String cust = "CUST-%03d".formatted(idx + 1);
                            String tkt = "TKT-%03d".formatted((idx % ticketSpace) + 1);
                            String op = opPrefix + "-" + (idx + 1);
                            long reqStart = System.nanoTime();
                            int code = sendReserve(cust, tkt, op);
                            latenciesNs[idx] = System.nanoTime() - reqStart;
                            statuses.computeIfAbsent(code, k -> new LongAdder()).increment();
                        } catch (Exception e) {
                            latenciesNs[idx] = 0;
                            transportErrors.incrementAndGet();
                        } finally {
                            sem.release();
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                });
            }
            startGate.countDown();
        }

        double elapsedSec = (System.nanoTime() - t0) / 1e9;
        return summarize(name, totalRequests, concurrency, elapsedSec, statuses, transportErrors.get(), latenciesNs);
    }

    static Result runAvailability(String name, int totalRequests, int concurrency) throws Exception {
        long[] latenciesNs = new long[totalRequests];
        var statuses = new ConcurrentHashMap<Integer, LongAdder>();
        var transportErrors = new AtomicInteger();
        var sem = new Semaphore(concurrency);
        var startGate = new CountDownLatch(1);
        long t0 = System.nanoTime();

        var req = HttpRequest.newBuilder()
                .uri(URI.create(SERVICE + "/api/v1/events/EVENT-001/availability"))
                .timeout(Duration.ofSeconds(10))
                .GET()
                .build();

        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < totalRequests; i++) {
                final int idx = i;
                pool.submit(() -> {
                    try {
                        startGate.await();
                        sem.acquire();
                        try {
                            long reqStart = System.nanoTime();
                            int code = HTTP.send(req, HttpResponse.BodyHandlers.discarding()).statusCode();
                            latenciesNs[idx] = System.nanoTime() - reqStart;
                            statuses.computeIfAbsent(code, k -> new LongAdder()).increment();
                        } catch (Exception e) {
                            latenciesNs[idx] = 0;
                            transportErrors.incrementAndGet();
                        } finally {
                            sem.release();
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                });
            }
            startGate.countDown();
        }

        double elapsedSec = (System.nanoTime() - t0) / 1e9;
        return summarize(name, totalRequests, concurrency, elapsedSec, statuses, transportErrors.get(), latenciesNs);
    }

    static int sendReserve(String cust, String tkt, String op) throws Exception {
        String body = "{\"customerId\":\"%s\",\"ticketId\":\"%s\",\"operationId\":\"%s\"}".formatted(cust, tkt, op);
        var req = HttpRequest.newBuilder()
                .uri(URI.create(SERVICE + "/api/v1/events/EVENT-001/reservations"))
                .timeout(Duration.ofSeconds(10))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        return HTTP.send(req, HttpResponse.BodyHandlers.discarding()).statusCode();
    }

    static Result summarize(String name, int total, int concurrency, double elapsedSec,
                            Map<Integer, LongAdder> statuses, int transportErrors, long[] latenciesNs) throws Exception {
        Arrays.sort(latenciesNs);
        var counts = new TreeMap<Integer, Integer>();
        statuses.forEach((k, v) -> counts.put(k, v.intValue()));
        double p50 = latenciesNs[(int) (total * 0.50)] / 1e6;
        double p95 = latenciesNs[(int) (total * 0.95)] / 1e6;
        double p99 = latenciesNs[(int) (total * 0.99)] / 1e6;
        double max = latenciesNs[total - 1] / 1e6;
        String stats = getBody(MOCK + "/__stats");
        return new Result(name, total, concurrency, elapsedSec, total / elapsedSec, counts, transportErrors, p50, p95, p99, max, stats);
    }

    static void printResult(Result r) {
        System.out.printf("[%s] %d reqs @ %d conc in %.2fs -> %.0f RPS | p50=%.1fms p95=%.1fms p99=%.1fms max=%.1fms%n",
                r.name, r.totalRequests, r.concurrency, r.elapsedSec, r.rps, r.p50Ms, r.p95Ms, r.p99Ms, r.maxMs);
        System.out.printf("  HTTP statuses: %s | transportErrors=%d%n", r.statusCounts, r.transportErrors);
        System.out.printf("  Downstream:    %s%n", r.downstreamStats);
    }

    static void resetMock(int tickets, int customers, int latencyMs) throws Exception {
        postNoBody("%s/__reset?tickets=%d&customers=%d&latencyMs=%d".formatted(MOCK, tickets, customers, latencyMs));
        // Clear Postgres reservation table via docker compose psql if invoked with CLEAR_DB_CMD
        String clearCmd = System.getenv("CLEAR_DB_CMD");
        if (clearCmd != null && !clearCmd.isBlank()) {
            Process p = new ProcessBuilder("bash", "-c", clearCmd).inheritIO().start();
            if (p.waitFor() != 0) throw new IllegalStateException("CLEAR_DB_CMD failed");
        }
    }

    static void postNoBody(String url) throws Exception {
        var req = HttpRequest.newBuilder().uri(URI.create(url)).POST(HttpRequest.BodyPublishers.noBody()).build();
        int code = HTTP.send(req, HttpResponse.BodyHandlers.discarding()).statusCode();
        if (code >= 400) throw new IllegalStateException("POST " + url + " -> " + code);
    }

    static String getBody(String url) throws Exception {
        var req = HttpRequest.newBuilder().uri(URI.create(url)).GET().build();
        return HTTP.send(req, HttpResponse.BodyHandlers.ofString()).body();
    }

    static void assertEqual(String label, int expected, int actual) {
        if (expected != actual) {
            throw new AssertionError(label + " FAILED: expected " + expected + " but got " + actual);
        }
    }
}
