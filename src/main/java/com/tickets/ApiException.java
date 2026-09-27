package com.tickets;

import org.springframework.http.HttpStatus;

/** A definitive answer for the client (404, 409, 422, 503...), rendered as {"status","error","message"}. */
class ApiException extends RuntimeException {

    final HttpStatus status;

    ApiException(HttpStatus status, String message) {
        super(message);
        this.status = status;
    }
}
