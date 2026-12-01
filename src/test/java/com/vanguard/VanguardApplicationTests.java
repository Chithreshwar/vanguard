package com.vanguard;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;

/**
 * Proves the Spring context wires up — every bean constructs, every {@code @Value} resolves,
 * no circular dependencies.
 *
 * <p>Kafka listeners and the Streams runtime are stopped from auto-starting so this needs no
 * broker, no Schema Registry and no Redis, which means it runs in CI. Previously it required
 * the full local stack to be up, so it could only ever pass on one laptop.
 */
@SpringBootTest(properties = {
        "spring.kafka.listener.auto-startup=false",
        "spring.kafka.streams.auto-startup=false"
})
class VanguardApplicationTests {

    @Test
    void contextLoads() {
        // Failure here means a bean definition or property placeholder is broken.
    }
}
