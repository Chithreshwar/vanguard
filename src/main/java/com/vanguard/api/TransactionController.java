package com.vanguard.api;

import com.vanguard.avro.Transaction;
import com.vanguard.kafka.TransactionProducer;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.Map;

@RestController
@RequestMapping("/api/transactions")
public class TransactionController {

    private final TransactionProducer producer;

    public TransactionController(TransactionProducer producer) {
        this.producer = producer;
    }

    @PostMapping
    public ResponseEntity<?> create(@RequestBody Map<String, Object> body) {
        String txnId   = (String) body.get("txnId");
        String userId  = (String) body.get("userId");
        Double amount  = ((Number) body.get("amount")).doubleValue();
        String currency = (String) body.getOrDefault("currency", "USD");
        long tsMillis  = body.get("timestamp") != null
                ? ((Number) body.get("timestamp")).longValue()
                : System.currentTimeMillis();

        Transaction txn = Transaction.newBuilder()
                .setTxnId(txnId)
                .setUserId(userId)
                .setAmount(amount)
                .setCurrency(currency)
                .setTimestamp(Instant.ofEpochMilli(tsMillis))
                .build();

        producer.send(txn.getTxnId().toString(), txn);

        return ResponseEntity.ok(Map.of("status", "sent", "txnId", txnId));
    }
}