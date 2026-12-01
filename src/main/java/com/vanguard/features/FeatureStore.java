package com.vanguard.features;

import com.vanguard.avro.UserFeatures;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;

/**
 * The online feature store: Redis, read on the inference path.
 *
 * <p><b>Layout.</b> One Redis hash per user, {@code features:user:{userId}}, with fields named
 * {@code {window}:{feature}}. One hash per user rather than one key per feature means a full
 * feature vector is a single {@code HGETALL} — one network round trip regardless of how many
 * features exist. Separate keys would need an N-key {@code MGET} or a pipeline, and the whole
 * point of the online store is that a read is one hop.
 *
 * <p><b>Why a hash and not a serialized blob.</b> Each window writes only its own fields, so the
 * three window sizes update independently without read-modify-write. A single JSON blob per user
 * would make every update a race between the three writers.
 *
 * <p><b>Last write wins, and that is correct here.</b> The features topic is keyed by
 * {@code userId}, so all of a user's updates land on one partition and are consumed in order by
 * one consumer. Within a window, Kafka Streams emits monotonically. So a later write for a given
 * {@code (user, window)} always carries a value at least as recent as the one it overwrites.
 *
 * <p><b>TTL.</b> Keys expire after {@code vanguard.features.ttl-hours} (default 25h, just over the
 * largest window) so dormant users do not accumulate forever. A read returning empty is therefore
 * "no recent activity", not "user does not exist".
 */
@Component
public class FeatureStore {

    private static final Logger log = LoggerFactory.getLogger(FeatureStore.class);

    private static final String FIELD_WINDOW_START = "window_start";
    private static final String FIELD_WINDOW_END = "window_end";
    private static final String FIELD_COMPUTED_AT = "computed_at";

    private final StringRedisTemplate redis;
    private final FeatureMetrics metrics;
    private final String keyPrefix;
    private final Duration ttl;

    public FeatureStore(StringRedisTemplate redis,
                        FeatureMetrics metrics,
                        @Value("${vanguard.features.redis-key-prefix}") String keyPrefix,
                        @Value("${vanguard.features.ttl-hours}") long ttlHours) {
        this.redis = redis;
        this.metrics = metrics;
        this.keyPrefix = keyPrefix;
        this.ttl = Duration.ofHours(ttlHours);
    }

    /** Upserts one window's features for one user. */
    public void write(UserFeatures features) {
        String key = key(features.getUserId());
        String window = features.getWindow();

        Map<String, String> fields = new LinkedHashMap<>();
        fields.put(window + ":txn_count", Long.toString(features.getTxnCount()));
        fields.put(window + ":amount_sum", Double.toString(features.getAmountSum()));
        fields.put(window + ":amount_avg", Double.toString(features.getAmountAvg()));
        fields.put(window + ":amount_max", Double.toString(features.getAmountMax()));
        fields.put(window + ":amount_min", Double.toString(features.getAmountMin()));
        fields.put(window + ":distinct_currencies", Integer.toString(features.getDistinctCurrencies()));
        fields.put(window + ":" + FIELD_WINDOW_START, Long.toString(features.getWindowStart().toEpochMilli()));
        fields.put(window + ":" + FIELD_WINDOW_END, Long.toString(features.getWindowEnd().toEpochMilli()));
        fields.put(window + ":" + FIELD_COMPUTED_AT, Long.toString(features.getComputedAt().toEpochMilli()));

        redis.opsForHash().putAll(key, fields);
        redis.expire(key, ttl);

        metrics.recordWrite(features.getComputedAt());
        log.debug("wrote {} fields for {} window={}", fields.size(), key, window);
    }

    /**
     * Reads a user's full feature vector. Timed, because this is the call that has to stay
     * under the latency budget — the timer measures the store read alone, with no HTTP in it.
     */
    public Optional<FeatureVector> read(String userId) {
        return metrics.timeRead(() -> {
            Map<Object, Object> raw = redis.opsForHash().entries(key(userId));
            if (raw.isEmpty()) {
                return Optional.empty();
            }
            return Optional.of(parse(userId, raw));
        });
    }

    private FeatureVector parse(String userId, Map<Object, Object> raw) {
        Map<String, Double> vector = new TreeMap<>();
        Map<String, Long> starts = new LinkedHashMap<>();
        Map<String, Long> ends = new LinkedHashMap<>();
        Map<String, Long> computed = new LinkedHashMap<>();

        for (Map.Entry<Object, Object> entry : raw.entrySet()) {
            String field = String.valueOf(entry.getKey());
            String value = String.valueOf(entry.getValue());

            int separator = field.indexOf(':');
            if (separator < 0) {
                continue;
            }
            String window = field.substring(0, separator);
            String name = field.substring(separator + 1);

            try {
                switch (name) {
                    case FIELD_WINDOW_START -> starts.put(window, Long.parseLong(value));
                    case FIELD_WINDOW_END -> ends.put(window, Long.parseLong(value));
                    case FIELD_COMPUTED_AT -> computed.put(window, Long.parseLong(value));
                    // Anything else is a feature: flatten to <feature>_<window>.
                    default -> vector.put(name + "_" + window, Double.parseDouble(value));
                }
            } catch (NumberFormatException malformed) {
                log.warn("Skipping unparseable field {}={} for user {}", field, value, userId);
            }
        }

        long now = System.currentTimeMillis();
        Map<String, FeatureVector.WindowMeta> windows = new TreeMap<>();
        computed.forEach((window, computedAtMillis) -> windows.put(window, new FeatureVector.WindowMeta(
                starts.containsKey(window) ? Instant.ofEpochMilli(starts.get(window)) : null,
                ends.containsKey(window) ? Instant.ofEpochMilli(ends.get(window)) : null,
                Instant.ofEpochMilli(computedAtMillis),
                Math.max(0L, (now - computedAtMillis) / 1000L))));

        return new FeatureVector(userId, vector, windows, vector.size());
    }

    private String key(String userId) {
        return keyPrefix + userId;
    }
}
