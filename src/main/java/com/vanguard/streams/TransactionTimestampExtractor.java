package com.vanguard.streams;

import com.vanguard.avro.Transaction;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.streams.processor.TimestampExtractor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;

/**
 * Makes windowing use <em>event time</em> — when the transaction actually happened —
 * instead of Kafka's record timestamp.
 *
 * <p>Why this exists: the default extractor returns the Kafka record timestamp, which
 * (under the default {@code CreateTime} config) is stamped by the producer at send time.
 * For live traffic those are close enough that the bug is invisible. For a replay, a
 * backfill, or an event delayed in transit they diverge, and the transaction lands in
 * the wrong window with nothing logged. Every windowed feature would inherit that error.
 *
 * <p>Falling back to partition time rather than wall-clock keeps a malformed record from
 * dragging stream time forward and prematurely closing windows for well-formed records.
 */
public class TransactionTimestampExtractor implements TimestampExtractor {

    private static final Logger log = LoggerFactory.getLogger(TransactionTimestampExtractor.class);

    @Override
    public long extract(ConsumerRecord<Object, Object> record, long partitionTime) {
        if (record.value() instanceof Transaction txn) {
            Instant eventTime = txn.getTimestamp();
            if (eventTime != null && eventTime.toEpochMilli() > 0L) {
                return eventTime.toEpochMilli();
            }
        }

        long fallback = partitionTime >= 0L ? partitionTime : record.timestamp();
        log.warn("No usable event time on {}-{}@{}; falling back to {}",
                record.topic(), record.partition(), record.offset(), fallback);
        return fallback;
    }
}
