package com.vanguard.features;

import java.time.Instant;
import java.util.Map;

/**
 * What a model actually consumes: a flat map of named numeric features.
 *
 * <p>Feature names are {@code <feature>_<window>}, e.g. {@code txn_count_5m}. Values are all
 * doubles — a count is conceptually a long, but anything reading this feeds a model that takes
 * a numeric vector, so one type keeps the contract simple.
 *
 * <p>{@code windows} carries the provenance a caller needs to decide whether to trust a value:
 * which window it came from and how old it is. Features without that are unusable in practice,
 * because a count of 1 means something very different a second into a window than four minutes in.
 */
public record FeatureVector(
        String userId,
        Map<String, Double> vector,
        Map<String, WindowMeta> windows,
        int featureCount
) {

    /**
     * @param ageSeconds seconds between {@code computedAt} and the moment this was read —
     *                   the staleness of the value, which is the number an SLO is written against
     */
    public record WindowMeta(
            Instant windowStart,
            Instant windowEnd,
            Instant computedAt,
            long ageSeconds
    ) {
    }
}
