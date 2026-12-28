package com.tickets;

import io.github.resilience4j.bulkhead.annotation.Bulkhead;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

/** Same paths and shapes as the provider's contract; partnerId is ours to add, so clients don't send it. */
@RestController
@RequestMapping("/api/v1/events/{eventId}")
class ReservationController {

    record ReserveRequest(@NotBlank String customerId, @NotBlank String ticketId, @NotBlank String operationId) {}

    private final ReservationService reservations;

    ReservationController(ReservationService reservations) {
        this.reservations = reservations;
    }

    @GetMapping(value = "/availability", produces = MediaType.APPLICATION_JSON_VALUE)
    ResponseEntity<byte[]> availability(@PathVariable String eventId) {
        return ResponseEntity.ok()
                .contentType(MediaType.APPLICATION_JSON)
                .body(reservations.availability(eventId));
    }

    @Bulkhead(name = "reservations")
    @PostMapping("/reservations")
    @ResponseStatus(HttpStatus.CREATED)
    ReservationService.Reservation reserve(@PathVariable String eventId, @Valid @RequestBody ReserveRequest req) {
        return reservations.reserve(eventId, req.customerId(), req.ticketId(), req.operationId());
    }

    @DeleteMapping("/reservations/{reservationId}")
    void cancel(@PathVariable String eventId, @PathVariable String reservationId) {
        reservations.cancel(eventId, reservationId);
    }
}
