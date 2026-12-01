package com.vanguard.api;

import com.vanguard.features.FeatureStore;
import com.vanguard.features.FeatureVector;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;

/**
 * The read path — what a model calls at inference time.
 *
 * <p>This is the endpoint the whole architecture exists to make fast. It does no computation:
 * every number it returns was calculated when the event arrived, not when the question was
 * asked. That inversion is the point of a feature store.
 */
@RestController
@RequestMapping("/api/features")
public class FeatureController {

    private final FeatureStore store;

    public FeatureController(FeatureStore store) {
        this.store = store;
    }

    @GetMapping("/{userId}")
    public ResponseEntity<Object> get(@PathVariable String userId) {
        Optional<FeatureVector> features = store.read(userId);

        if (features.isEmpty()) {
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("error", "no_features");
            body.put("userId", userId);
            body.put("detail", "No features in the online store for this user. "
                    + "Either no transactions have been seen, or they fell outside the retention window.");
            return ResponseEntity.status(HttpStatus.NOT_FOUND).body(body);
        }

        return ResponseEntity.ok(features.get());
    }
}
