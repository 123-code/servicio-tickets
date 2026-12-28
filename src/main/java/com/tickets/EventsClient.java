package com.tickets;

import io.github.resilience4j.bulkhead.annotation.Bulkhead;
import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import io.github.resilience4j.retry.annotation.Retry;
import java.util.Map;
import java.util.function.Supplier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestClient;

/** The event provider: owns the ticket inventory, shared with other sales channels. */
@Component
class EventsClient {

    record Reservation(String reservationId, String eventId, String ticketId, String customerId, String status) {}

    private record ProviderError(Integer status, String error, String message) {}

    /** Set when an invocation of reserve() passes the breaker/bulkhead and actually dispatches an HTTP call. */
    static final ThreadLocal<Boolean> NETWORK_ATTEMPTED = new ThreadLocal<>();

    private final RestClient http;
    private final String partnerId;

    EventsClient(RestClient.Builder builder, @Value("${clients.events.url}") String url,
                 @Value("${clients.events.partner-id}") String partnerId) {
        this.http = builder.baseUrl(url).build();
        this.partnerId = partnerId;
    }

    /** Passed through byte-for-byte untouched without Jackson parse/re-serialize overhead. */
    @Retry(name = "events")
    @CircuitBreaker(name = "events")
    @Bulkhead(name = "events")
    byte[] availability(String eventId) {
        byte[] body = answer(() -> http.get()
                .uri("/api/v1/events/{eventId}/availability", eventId)
                .retrieve()
                .body(byte[].class));
        return body != null ? body : new byte[0];
    }

    /** Retrying is safe: the provider dedupes on operationId, so a replay returns the same reservation. */
    @Retry(name = "events")
    @CircuitBreaker(name = "events")
    @Bulkhead(name = "events")
    Reservation reserve(String eventId, String customerId, String ticketId, String operationId) {
        NETWORK_ATTEMPTED.set(Boolean.TRUE);
        return answer(() -> http.post()
                .uri("/api/v1/events/{eventId}/reservations", eventId)
                .body(Map.of("customerId", customerId, "ticketId", ticketId,
                        "partnerId", partnerId, "operationId", operationId))
                .retrieve()
                .body(Reservation.class));
    }

    /** Idempotent on the provider side: cancelling twice is a 200 with no effect. */
    @Retry(name = "events")
    @CircuitBreaker(name = "events")
    @Bulkhead(name = "events")
    void cancel(String eventId, String reservationId) {
        answer(() -> http.delete()
                .uri("/api/v1/events/{eventId}/reservations/{reservationId}", eventId, reservationId)
                .retrieve()
                .toBodilessEntity());
    }

    /** 404/409 are the provider's final word: surface its own message. Other 4xx mean we broke the contract. */
    private static <T> T answer(Supplier<T> call) {
        try {
            return call.get();
        } catch (HttpClientErrorException e) {
            HttpStatus status = HttpStatus.valueOf(e.getStatusCode().value());
            if (status != HttpStatus.NOT_FOUND && status != HttpStatus.CONFLICT) {
                throw new ApiException(HttpStatus.INTERNAL_SERVER_ERROR, "Event service rejected the request: " + status);
            }
            ProviderError body = e.getResponseBodyAs(ProviderError.class);
            throw new ApiException(status, body != null && body.message() != null ? body.message() : status.getReasonPhrase());
        }
    }
}
