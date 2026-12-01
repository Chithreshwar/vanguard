package com.vanguard.api;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Positive;

/**
 * Validated request body for publishing a transaction.
 *
 * <p>Replaces the untyped {@code Map<String, Object>} the controller used to take, where a
 * missing {@code amount} threw a NullPointerException and a string {@code amount} threw a
 * ClassCastException — both surfacing to the caller as a bare HTTP 500 with no explanation.
 *
 * @param currency  optional 3-letter ISO code; defaults to USD
 * @param timestamp optional event time in epoch millis; defaults to now
 */
public record TransactionRequest(

        @NotBlank(message = "txnId is required")
        String txnId,

        @NotBlank(message = "userId is required")
        String userId,

        @NotNull(message = "amount is required")
        @Positive(message = "amount must be greater than zero")
        Double amount,

        @Pattern(regexp = "^[A-Z]{3}$", message = "currency must be a 3-letter uppercase ISO code")
        String currency,

        Long timestamp
) {
}
