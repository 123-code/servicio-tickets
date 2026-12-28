import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Stand-in for the customer + event services on :9090, speaking their documented contracts.
 * Run: java mocks/Downstream.java
 *
 * Defaults (override via env vars MOCK_PORT, MOCK_TICKETS, MOCK_CUSTOMERS, MOCK_LATENCY_MS):
 * - Customers: CUST-001..CUST-600 are ACTIVE, CUST-INACTIVE / CUST-BLOCKED are disabled, anything else is 404.
 * - EVENT-001 has TKT-001..TKT-100. Other channels can buy directly: POST here with another partnerId.
 * - Break a service:  curl -X POST 'localhost:9090/__mode/events?set=down'   (up | down | slow | flaky)
 * - Stats / reset:    curl localhost:9090/__stats  |  curl -X POST 'localhost:9090/__reset?tickets=500&customers=20000'
 */
public class Downstream {

    static final Map<String, String> modes = new ConcurrentHashMap<>(Map.of("customers", "up", "events", "up"));
    static final ReentrantLock inventoryLock = new ReentrantLock();
    static final TreeSet<String> free = new TreeSet<>();
    static final Map<String, String[]> reservations = new HashMap<>(); // id -> {ticket, customer, status}
    static final Map<String, String> activeByCustomer = new HashMap<>(); // customer -> reservationId (O(1) lookup)
    static final Map<String, String> byOperation = new HashMap<>();
    static final Map<String, String> customers = new ConcurrentHashMap<>();

    static final AtomicLong customerHits = new AtomicLong();
    static final AtomicLong availabilityHits = new AtomicLong();
    static final AtomicLong reserveHits = new AtomicLong();
    static final AtomicLong cancelHits = new AtomicLong();

    static volatile int totalTickets = intEnv("MOCK_TICKETS", 100);
    static volatile int totalCustomers = intEnv("MOCK_CUSTOMERS", 600);
    static volatile int latencyMs = intEnv("MOCK_LATENCY_MS", 0);

    public static void main(String[] args) throws IOException {
        int port = intEnv("MOCK_PORT", 9090);
        resetState(totalTickets, totalCustomers);
        var server = HttpServer.create(new InetSocketAddress(port), 4096);
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        server.createContext("/__mode/", ex -> {
            String service = ex.getRequestURI().getPath().substring("/__mode/".length());
            modes.put(service, ex.getRequestURI().getQuery().replace("set=", ""));
            System.out.println(service + " -> " + modes.get(service));
            reply(ex, 200, "{\"" + service + "\":\"" + modes.get(service) + "\"}");
        });
        server.createContext("/__stats", ex -> {
            int freeCount;
            int reservedCount;
            inventoryLock.lock();
            try {
                freeCount = free.size();
                reservedCount = activeByCustomer.size();
            } finally {
                inventoryLock.unlock();
            }
            reply(ex, 200, """
                    {"customerHits":%d,"availabilityHits":%d,"reserveHits":%d,"cancelHits":%d,"totalTickets":%d,"reservedCount":%d,"freeCount":%d}"""
                    .formatted(customerHits.get(), availabilityHits.get(), reserveHits.get(), cancelHits.get(),
                            totalTickets, reservedCount, freeCount));
        });
        server.createContext("/__reset", ex -> {
            String query = ex.getRequestURI().getQuery();
            int t = queryInt(query, "tickets", totalTickets);
            int c = queryInt(query, "customers", totalCustomers);
            latencyMs = queryInt(query, "latencyMs", latencyMs);
            resetState(t, c);
            modes.put("customers", "up");
            modes.put("events", "up");
            reply(ex, 200, "{\"tickets\":%d,\"customers\":%d,\"latencyMs\":%d}".formatted(t, c, latencyMs));
        });
        server.createContext("/api/v1/customers/", ex -> { if (healthy("customers", ex)) customer(ex); });
        server.createContext("/api/v1/events/", ex -> { if (healthy("events", ex)) events(ex); });
        server.start();
        System.out.printf("customers (%d) + events (%d tickets) mocks on :%d (latencyMs=%d)%n",
                totalCustomers, totalTickets, port, latencyMs);
    }

    static void resetState(int tickets, int customerCount) {
        inventoryLock.lock();
        try {
            totalTickets = tickets;
            totalCustomers = customerCount;
            free.clear();
            reservations.clear();
            activeByCustomer.clear();
            byOperation.clear();
            for (int i = 1; i <= tickets; i++) {
                free.add("TKT-%03d".formatted(i));
            }
        } finally {
            inventoryLock.unlock();
        }
        customers.clear();
        customers.put("CUST-INACTIVE", "INACTIVE");
        customers.put("CUST-BLOCKED", "BLOCKED");
        for (int i = 1; i <= customerCount; i++) {
            customers.put("CUST-%03d".formatted(i), "ACTIVE");
        }
        customerHits.set(0);
        availabilityHits.set(0);
        reserveHits.set(0);
        cancelHits.set(0);
    }

    static void customer(HttpExchange ex) throws IOException {
        customerHits.incrementAndGet();
        maybeSleep();
        String id = ex.getRequestURI().getPath().substring("/api/v1/customers/".length());
        String status = customers.get(id);
        if (status == null) { reply(ex, 404, "{\"error\":\"Customer not found: " + id + "\"}"); return; }
        reply(ex, 200, "{\"customerId\":\"%s\",\"name\":\"Customer %s\",\"status\":\"%s\"}".formatted(id, id, status));
    }

    static void events(HttpExchange ex) throws IOException {
        String[] path = ex.getRequestURI().getPath().split("/"); // "", api, v1, events, {eventId}, ...
        if (path.length < 6) { error(ex, 404, "No such endpoint"); return; }
        String eventId = path[4];
        if (!eventId.equals("EVENT-001")) { error(ex, 404, "Event not found: " + eventId); return; }
        String method = ex.getRequestMethod();

        if (method.equals("GET") && path.length == 6 && path[5].equals("availability")) {
            availabilityHits.incrementAndGet();
            maybeSleep();
            List<String> snapshot;
            int cap;
            inventoryLock.lock();
            try {
                snapshot = new ArrayList<>(free);
                cap = totalTickets;
            } finally {
                inventoryLock.unlock();
            }
            StringBuilder sb = new StringBuilder(64 + snapshot.size() * 12);
            sb.append("{\"eventId\":\"").append(eventId)
                    .append("\",\"totalCapacity\":").append(cap)
                    .append(",\"availableTickets\":").append(snapshot.size())
                    .append(",\"availableTicketIds\":[");
            for (int i = 0; i < snapshot.size(); i++) {
                if (i > 0) sb.append(',');
                sb.append('"').append(snapshot.get(i)).append('"');
            }
            sb.append("]}");
            reply(ex, 200, sb.toString());
        } else if (method.equals("POST") && path.length == 6) {
            reserveHits.incrementAndGet();
            String body = new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            maybeSleep();
            String customer = field(body, "customerId"), ticket = field(body, "ticketId"), op = field(body, "operationId");
            if (customer == null || ticket == null || op == null || field(body, "partnerId") == null) {
                error(ex, 400, "customerId, ticketId, partnerId and operationId must not be blank"); return;
            }

            int status;
            String responseJson;
            inventoryLock.lock();
            try {
                String id = byOperation.get(op);
                if (id == null) { // idempotency: a replayed operationId returns the original reservation
                    int n = parseTicketNumber(ticket);
                    if (n < 1 || n > totalTickets) {
                        status = 404;
                        responseJson = errorJson(404, "Ticket not found: " + ticket);
                    } else if (!free.contains(ticket)) {
                        status = 409;
                        responseJson = errorJson(409, "Ticket already reserved: " + ticket);
                    } else if (activeByCustomer.containsKey(customer)) {
                        status = 409;
                        responseJson = errorJson(409, "Customer already has reservation for event");
                    } else {
                        id = "RES-" + UUID.randomUUID().toString().substring(0, 8);
                        free.remove(ticket);
                        reservations.put(id, new String[] {ticket, customer, "CONFIRMED"});
                        activeByCustomer.put(customer, id);
                        byOperation.put(op, id);
                        status = 201;
                        responseJson = "{\"reservationId\":\"%s\",\"eventId\":\"%s\",\"ticketId\":\"%s\",\"customerId\":\"%s\",\"status\":\"CONFIRMED\"}"
                                .formatted(id, eventId, ticket, customer);
                    }
                } else {
                    String[] r = reservations.get(id);
                    status = 201;
                    responseJson = "{\"reservationId\":\"%s\",\"eventId\":\"%s\",\"ticketId\":\"%s\",\"customerId\":\"%s\",\"status\":\"%s\"}"
                            .formatted(id, eventId, r[0], r[1], r[2]);
                }
            } finally {
                inventoryLock.unlock();
            }
            reply(ex, status, responseJson);
        } else if (method.equals("DELETE") && path.length == 7) {
            cancelHits.incrementAndGet();
            maybeSleep();
            boolean found;
            inventoryLock.lock();
            try {
                String[] r = reservations.get(path[6]);
                found = r != null;
                if (found && r[2].equals("CONFIRMED")) {
                    r[2] = "CANCELLED";
                    free.add(r[0]);
                    activeByCustomer.remove(r[1]);
                }
            } finally {
                inventoryLock.unlock();
            }
            if (!found) { error(ex, 404, "Reservation not found: " + path[6]); return; }
            reply(ex, 200, "");
        } else {
            error(ex, 404, "No such endpoint");
        }
    }

    static int parseTicketNumber(String ticket) {
        if (!ticket.startsWith("TKT-")) return 0;
        try { return Integer.parseInt(ticket.substring(4)); } catch (NumberFormatException e) { return 0; }
    }

    static void maybeSleep() {
        int ms = latencyMs;
        if (ms > 0) {
            try { Thread.sleep(ms); } catch (InterruptedException ignored) { Thread.currentThread().interrupt(); }
        }
    }

    /** Applies the failure mode set via /__mode. Returns false if the request was already answered. */
    static boolean healthy(String service, HttpExchange ex) throws IOException {
        switch (modes.get(service)) {
            case "down" -> { error(ex, 503, service + " unavailable"); return false; }
            case "flaky" -> { if (Math.random() < 0.5) { error(ex, 503, service + " unavailable"); return false; } }
            case "slow" -> { try { Thread.sleep(5_000); } catch (InterruptedException ignored) { } }
            default -> { }
        }
        return true;
    }

    static int intEnv(String key, int fallback) {
        String val = System.getenv(key);
        return val != null && !val.isBlank() ? Integer.parseInt(val) : fallback;
    }

    static int queryInt(String query, String key, int fallback) {
        if (query == null) return fallback;
        for (String pair : query.split("&")) {
            int eq = pair.indexOf('=');
            if (eq > 0 && pair.substring(0, eq).equals(key)) {
                return Integer.parseInt(pair.substring(eq + 1));
            }
        }
        return fallback;
    }

    static String field(String json, String name) {
        Matcher m = Pattern.compile("\"" + name + "\"\\s*:\\s*\"([^\"]+)\"").matcher(json);
        return m.find() ? m.group(1) : null;
    }

    static String errorJson(int status, String message) {
        String reason = switch (status) { case 400 -> "Bad Request"; case 404 -> "Not Found"; case 409 -> "Conflict"; default -> "Service Unavailable"; };
        return "{\"status\":%d,\"error\":\"%s\",\"message\":\"%s\"}".formatted(status, reason, message);
    }

    static void error(HttpExchange ex, int status, String message) throws IOException {
        reply(ex, status, errorJson(status, message));
    }

    static void reply(HttpExchange ex, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", "application/json");
        ex.sendResponseHeaders(status, bytes.length == 0 ? -1 : bytes.length);
        try (var out = ex.getResponseBody()) { out.write(bytes); }
    }
}
