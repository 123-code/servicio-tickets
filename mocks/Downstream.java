import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.HashMap;
import java.util.Map;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Stand-in for the customer + event services on :9090, speaking their documented contracts.
 * Run: java mocks/Downstream.java
 *
 * Customers: CUST-001..CUST-600 are ACTIVE, CUST-INACTIVE / CUST-BLOCKED are disabled, anything else is 404.
 * EVENT-001 has TKT-001..TKT-100. Other channels can buy directly: POST here with another partnerId.
 * Break a service:  curl -X POST 'localhost:9090/__mode/events?set=down'   (up | down | slow | flaky)
 */
public class Downstream {

    static final Map<String, String> modes = new ConcurrentHashMap<>(Map.of("customers", "up", "events", "up"));
    static final TreeSet<String> free = new TreeSet<>();
    static final Map<String, String[]> reservations = new HashMap<>(); // id -> {ticket, customer, status}
    static final Map<String, String> byOperation = new HashMap<>();
    static final Map<String, String> customers = new HashMap<>(Map.of("CUST-INACTIVE", "INACTIVE", "CUST-BLOCKED", "BLOCKED"));

    public static void main(String[] args) throws IOException {
        for (int i = 1; i <= 100; i++) free.add("TKT-%03d".formatted(i));
        for (int i = 1; i <= 600; i++) customers.put("CUST-%03d".formatted(i), "ACTIVE");
        var server = HttpServer.create(new InetSocketAddress(9090), 0);
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        server.createContext("/__mode/", ex -> {
            String service = ex.getRequestURI().getPath().substring("/__mode/".length());
            modes.put(service, ex.getRequestURI().getQuery().replace("set=", ""));
            System.out.println(service + " -> " + modes.get(service));
            reply(ex, 200, "{\"" + service + "\":\"" + modes.get(service) + "\"}");
        });
        server.createContext("/api/v1/customers/", ex -> { if (healthy("customers", ex)) customer(ex); });
        server.createContext("/api/v1/events/", ex -> { if (healthy("events", ex)) events(ex); });
        server.start();
        System.out.println("customers + events mocks on :9090");
    }

    static void customer(HttpExchange ex) throws IOException {
        String id = ex.getRequestURI().getPath().substring("/api/v1/customers/".length());
        String status = customers.get(id);
        if (status == null) { reply(ex, 404, "{\"error\":\"Customer not found: " + id + "\"}"); return; }
        reply(ex, 200, "{\"customerId\":\"%s\",\"name\":\"Customer %s\",\"status\":\"%s\"}".formatted(id, id, status));
    }

    static synchronized void events(HttpExchange ex) throws IOException {
        String[] path = ex.getRequestURI().getPath().split("/"); // "", api, v1, events, {eventId}, ...
        String eventId = path[4];
        if (!eventId.equals("EVENT-001")) { error(ex, 404, "Event not found: " + eventId); return; }
        String method = ex.getRequestMethod();

        if (method.equals("GET") && path.length == 6 && path[5].equals("availability")) {
            reply(ex, 200, "{\"eventId\":\"%s\",\"totalCapacity\":100,\"availableTickets\":%d,\"availableTicketIds\":[%s]}"
                    .formatted(eventId, free.size(), String.join(",", free.stream().map(t -> "\"" + t + "\"").toList())));
        } else if (method.equals("POST") && path.length == 6) {
            String body = new String(ex.getRequestBody().readAllBytes());
            String customer = field(body, "customerId"), ticket = field(body, "ticketId"), op = field(body, "operationId");
            if (customer == null || ticket == null || op == null || field(body, "partnerId") == null) {
                error(ex, 400, "customerId, ticketId, partnerId and operationId must not be blank"); return;
            }
            String id = byOperation.get(op);
            if (id == null) { // idempotency: a replayed operationId returns the original reservation
                int n = ticket.startsWith("TKT-") ? Integer.parseInt(ticket.substring(4)) : 0;
                if (n < 1 || n > 100) { error(ex, 404, "Ticket not found: " + ticket); return; }
                if (!free.contains(ticket)) { error(ex, 409, "Ticket already reserved: " + ticket); return; }
                if (reservations.values().stream().anyMatch(r -> r[1].equals(customer) && r[2].equals("CONFIRMED"))) {
                    error(ex, 409, "Customer already has reservation for event"); return;
                }
                id = "RES-" + UUID.randomUUID().toString().substring(0, 8);
                free.remove(ticket);
                reservations.put(id, new String[] {ticket, customer, "CONFIRMED"});
                byOperation.put(op, id);
            }
            String[] r = reservations.get(id);
            reply(ex, 201, "{\"reservationId\":\"%s\",\"eventId\":\"%s\",\"ticketId\":\"%s\",\"customerId\":\"%s\",\"status\":\"%s\"}"
                    .formatted(id, eventId, r[0], r[1], r[2]));
        } else if (method.equals("DELETE") && path.length == 7) {
            String[] r = reservations.get(path[6]);
            if (r == null) { error(ex, 404, "Reservation not found: " + path[6]); return; }
            if (r[2].equals("CONFIRMED")) { r[2] = "CANCELLED"; free.add(r[0]); }
            reply(ex, 200, "");
        } else {
            error(ex, 404, "No such endpoint");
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

    static String field(String json, String name) {
        Matcher m = Pattern.compile("\"" + name + "\"\\s*:\\s*\"([^\"]+)\"").matcher(json);
        return m.find() ? m.group(1) : null;
    }

    static void error(HttpExchange ex, int status, String message) throws IOException {
        String reason = switch (status) { case 400 -> "Bad Request"; case 404 -> "Not Found"; case 409 -> "Conflict"; default -> "Service Unavailable"; };
        reply(ex, status, "{\"status\":%d,\"error\":\"%s\",\"message\":\"%s\"}".formatted(status, reason, message));
    }

    static void reply(HttpExchange ex, int status, String body) throws IOException {
        byte[] bytes = body.getBytes();
        ex.getResponseHeaders().set("Content-Type", "application/json");
        ex.sendResponseHeaders(status, bytes.length == 0 ? -1 : bytes.length);
        try (var out = ex.getResponseBody()) { out.write(bytes); }
    }
}
