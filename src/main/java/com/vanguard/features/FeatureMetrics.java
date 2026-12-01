package com.vanguard.features;

import com.vanguard.streams.DlqDeserializationExceptionHandler;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

/**
 * The four numbers that say whether this system is actually working.
 *
 * <ul>
 *   <li><b>Read latency</b> (timer, with a histogram) — the SLO. A mean is useless here;
 *       what matters is the tail, so this publishes a percentile histogram that Prometheus
 *       aggregates into real p95/p99 rather than pre-computed client-side quantiles.</li>
 *   <li><b>Features written</b> (counter) — throughput; flat means the pipeline has stalled.</li>
 *   <li><b>Freshness</b> (gauge) — seconds since the newest feature was computed. This is the
 *       metric that catches the failure mode nothing else does: the API serving fast, healthy
 *       responses built from hours-old numbers. Fast and wrong looks exactly like fast and
 *       right on a latency dashboard.</li>
 *   <li><b>DLQ depth</b> (gauge) — poison records seen. Non-zero means data is being dropped
 *       from the aggregates.</li>
 * </ul>
 *
 * <p>A counter only ever increases and is read as a rate; a gauge is a point-in-time value that
 * can move either way. Freshness and DLQ count are sampled state, hence gauges.
 */
@Component
public class FeatureMetrics {

    private final Timer readTimer;
    private final Counter writeCounter;
    private final AtomicLong lastComputedAtMillis = new AtomicLong(0L);

    public FeatureMetrics(MeterRegistry registry) {
        this.readTimer = Timer.builder("vanguard.feature.read")
                .description("Latency of a feature-vector read from the online store")
                .publishPercentileHistogram()
                .register(registry);

        this.writeCounter = Counter.builder("vanguard.features.written")
                .description("Feature records written to the online store")
                .register(registry);

        Gauge.builder("vanguard.feature.freshness.seconds", this, FeatureMetrics::freshnessSeconds)
                .description("Seconds since the most recently computed feature record; -1 if none seen")
                .register(registry);

        Gauge.builder("vanguard.dlq.records", () -> (double) DlqDeserializationExceptionHandler.routedCount())
                .description("Records routed to the dead-letter topic since startup")
                .register(registry);
    }

    public <T> T timeRead(Supplier<T> read) {
        return readTimer.record(read);
    }

    public void recordWrite(Instant computedAt) {
        writeCounter.increment();
        if (computedAt != null) {
            lastComputedAtMillis.accumulateAndGet(computedAt.toEpochMilli(), Math::max);
        }
    }

    private double freshnessSeconds() {
        long last = lastComputedAtMillis.get();
        if (last == 0L) {
            return -1.0d;
        }
        return Math.max(0.0d, (System.currentTimeMillis() - last) / 1000.0d);
    }
}
