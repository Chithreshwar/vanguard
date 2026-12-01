package com.vanguard.streams;

import com.vanguard.avro.FeatureAccumulator;
import com.vanguard.avro.Transaction;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/**
 * Pure functions over the windowed accumulator.
 *
 * <p>Each step returns a <em>new</em> accumulator rather than mutating the one it was given.
 * Mutate-and-return is the common shortcut in Kafka Streams examples and usually works, but
 * the record cache can hold a reference to the value you just returned, so in-place mutation
 * makes the cached copy and the store copy the same object. Allocating per record costs
 * nothing at this volume and removes the question entirely.
 */
final class FeatureAccumulatorOps {

    private FeatureAccumulatorOps() {
    }

    static FeatureAccumulator empty() {
        return FeatureAccumulator.newBuilder()
                .setCount(0L)
                .setSum(0.0d)
                .setMax(null)
                .setMin(null)
                .setCurrencies(new ArrayList<>())
                .setLastTxnAt(null)
                .build();
    }

    static FeatureAccumulator add(FeatureAccumulator acc, Transaction txn) {
        double amount = txn.getAmount();

        List<String> currencies = new ArrayList<>(acc.getCurrencies());
        String currency = txn.getCurrency();
        if (currency != null && !currencies.contains(currency)) {
            currencies.add(currency);
        }

        Instant lastTxnAt = acc.getLastTxnAt();
        Instant eventTime = txn.getTimestamp();
        if (eventTime != null && (lastTxnAt == null || eventTime.isAfter(lastTxnAt))) {
            lastTxnAt = eventTime;
        }

        return FeatureAccumulator.newBuilder()
                .setCount(acc.getCount() + 1L)
                .setSum(acc.getSum() + amount)
                .setMax(acc.getMax() == null ? amount : Math.max(acc.getMax(), amount))
                .setMin(acc.getMin() == null ? amount : Math.min(acc.getMin(), amount))
                .setCurrencies(currencies)
                .setLastTxnAt(lastTxnAt)
                .build();
    }
}
