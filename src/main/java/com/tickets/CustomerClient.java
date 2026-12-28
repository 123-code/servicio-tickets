package com.tickets;

import io.github.resilience4j.bulkhead.annotation.Bulkhead;
import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import io.github.resilience4j.retry.annotation.Retry;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestClient;

/** GET /api/v1/customers/{customerId} */
@Component
class CustomerClient {

    record Customer(String customerId, String name, String status) {}

    private final RestClient http;

    CustomerClient(RestClient.Builder builder, @Value("${clients.customers.url}") String url) {
        this.http = builder.baseUrl(url).build();
    }

    @Retry(name = "customers")
    @CircuitBreaker(name = "customers")
    @Bulkhead(name = "customers")
    Customer get(String customerId) {
        try {
            return http.get().uri("/api/v1/customers/{id}", customerId).retrieve().body(Customer.class);
        } catch (HttpClientErrorException.NotFound e) {
            throw new ApiException(HttpStatus.NOT_FOUND, "Customer not found: " + customerId);
        }
    }
}
