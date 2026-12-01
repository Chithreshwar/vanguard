package com.vanguard.api;

import com.vanguard.avro.Transaction;
import com.vanguard.kafka.TransactionProducer;
import jakarta.validation.Valid;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.support.SendResult;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** Ingestion endpoint: accepts a transaction and publishes it to the raw topic. */
@RestController
@RequestMapping("/api/transactions")
public class TransactionController {

    private static final String DEFAULT_CURRENCY = "USD";
    private static final long ACK_TIMEOUT_SECONDS = 5L;

    private final TransactionProducer producer;

    public TransactionController(TransactionProducer producer) {
        this.producer = producer;
    }

    @PostMapping
    public ResponseEntity<Map<String, Object>> publish(@Valid @RequestBody TransactionRequest request)
            throws ExecutionException, InterruptedException, TimeoutException {

        Transaction txn = Transaction.newBuilder()
                .setTxnId(request.txnId())
                .setUserId(request.userId())
                .setAmount(request.amount())
                .setCurrency(request.currency() == null ? DEFAULT_CURRENCY : request.currency())
                .setTimestamp(request.timestamp() == null
                        ? Instant.now()
                        : Instant.ofEpochMilli(request.timestamp()))
                .build();

        // Block until the broker acknowledges so a failed publish cannot look like a success.
        SendResult<String, Transaction> result =
                producer.send(txn).get(ACK_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        RecordMetadata metadata = result.getRecordMetadata();

        Map<String, Object> body = new LinkedHashMap<>();
        body.put("status", "acknowledged");
        body.put("txnId", txn.getTxnId());
        body.put("userId", txn.getUserId());
        body.put("topic", metadata.topic());
        body.put("partition", metadata.partition());
        body.put("offset", metadata.offset());
        return ResponseEntity.status(HttpStatus.ACCEPTED).body(body);
    }
}
