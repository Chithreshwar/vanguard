package com.vanguard.api;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

/**
 * Turns failures into useful HTTP responses.
 *
 * <p>The distinction that matters here is between "your request was wrong" (4xx, the caller
 * can fix it) and "we could not reach Kafka" (5xx, the caller should retry). Without this,
 * both arrive as an opaque 500.
 */
@RestControllerAdvice
public class GlobalExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(GlobalExceptionHandler.class);

    @ExceptionHandler(MethodArgumentNotValidException.class)
    public ResponseEntity<Map<String, Object>> onValidationFailure(MethodArgumentNotValidException ex) {
        Map<String, String> fields = new LinkedHashMap<>();
        ex.getBindingResult().getFieldErrors()
                .forEach(error -> fields.put(error.getField(), error.getDefaultMessage()));
        return ResponseEntity.badRequest().body(error("validation_failed", fields));
    }

    @ExceptionHandler(HttpMessageNotReadableException.class)
    public ResponseEntity<Map<String, Object>> onUnreadableBody(HttpMessageNotReadableException ex) {
        return ResponseEntity.badRequest().body(error("malformed_json", ex.getMostSpecificCause().getMessage()));
    }

    /** The broker did not acknowledge within the timeout; the write may or may not have landed. */
    @ExceptionHandler(TimeoutException.class)
    public ResponseEntity<Map<String, Object>> onAckTimeout(TimeoutException ex) {
        log.error("Broker acknowledgement timed out", ex);
        return ResponseEntity.status(HttpStatus.GATEWAY_TIMEOUT)
                .body(error("broker_ack_timeout", "Publish not confirmed within the timeout; safe to retry with the same txnId."));
    }

    /** The send itself failed — the record definitely did not reach the topic. */
    @ExceptionHandler(ExecutionException.class)
    public ResponseEntity<Map<String, Object>> onPublishFailure(ExecutionException ex) {
        Throwable cause = ex.getCause() == null ? ex : ex.getCause();
        log.error("Publish to Kafka failed", cause);
        return ResponseEntity.status(HttpStatus.BAD_GATEWAY)
                .body(error("publish_failed", cause.getMessage()));
    }

    @ExceptionHandler(InterruptedException.class)
    public ResponseEntity<Map<String, Object>> onInterrupted(InterruptedException ex) {
        Thread.currentThread().interrupt();
        log.error("Interrupted while awaiting broker acknowledgement", ex);
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                .body(error("interrupted", "Request thread was interrupted."));
    }

    private static Map<String, Object> error(String code, Object detail) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("error", code);
        body.put("detail", detail);
        return body;
    }
}
