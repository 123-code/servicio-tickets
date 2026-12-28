package com.tickets;

import io.github.resilience4j.bulkhead.BulkheadFullException;
import java.util.Comparator;
import java.util.stream.Collectors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.validation.FieldError;
import org.springframework.web.ErrorResponse;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

/** Every error leaves in the contract's shape: {"status": 409, "error": "Conflict", "message": "..."}. */
@RestControllerAdvice
class ErrorHandler {

    record ApiError(int status, String error, String message) {}

    private static final Logger log = LoggerFactory.getLogger(ErrorHandler.class);

    @ExceptionHandler
    ResponseEntity<ApiError> api(ApiException e) {
        return body(e.status, e.getMessage());
    }

    @ExceptionHandler
    ResponseEntity<ApiError> overloaded(BulkheadFullException e) {
        return body(HttpStatus.SERVICE_UNAVAILABLE,
                "Reservation not completed: service overloaded. Retrying with the same operationId is safe");
    }

    @ExceptionHandler
    ResponseEntity<ApiError> invalid(MethodArgumentNotValidException e) {
        String message = e.getBindingResult().getFieldErrors().stream()
                .sorted(Comparator.comparing(FieldError::getField))
                .map(f -> f.getField() + ": " + f.getDefaultMessage())
                .collect(Collectors.joining("; "));
        return body(HttpStatus.BAD_REQUEST, message);
    }

    @ExceptionHandler
    ResponseEntity<ApiError> unreadable(HttpMessageNotReadableException e) {
        return body(HttpStatus.BAD_REQUEST, "Malformed JSON request");
    }

    @ExceptionHandler
    ResponseEntity<ApiError> unexpected(Exception e) {
        if (e instanceof ErrorResponse framework) { // unknown route, wrong method, etc.
            return body(HttpStatus.valueOf(framework.getStatusCode().value()), framework.getBody().getDetail());
        }
        log.error("unexpected error", e);
        return body(HttpStatus.INTERNAL_SERVER_ERROR, "Unexpected error");
    }

    private static ResponseEntity<ApiError> body(HttpStatus status, String message) {
        return ResponseEntity.status(status).body(new ApiError(status.value(), status.getReasonPhrase(), message));
    }
}
