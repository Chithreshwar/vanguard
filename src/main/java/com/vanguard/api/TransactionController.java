package com.vanguard.api;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.vanguard.kafka.TransactionProducer;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

@RestController
@RequestMapping("/api/transactions")
public class TransactionController {

    private final TransactionProducer producer;
    private final ObjectMapper objectMapper;

    public TransactionController(TransactionProducer producer, ObjectMapper objectMapper) {
        this.producer = producer;
        this.objectMapper = objectMapper;
    }

    @PostMapping
    public ResponseEntity<Map<String, String>> post(@RequestBody Map<String, Object> body)
            throws JsonProcessingException {
        String txnId = (String) body.get("txnId");
        String payload = objectMapper.writeValueAsString(body);
        producer.send(txnId, payload);
        return ResponseEntity.ok(Map.of("status", "sent", "txnId", txnId));
    }
}
