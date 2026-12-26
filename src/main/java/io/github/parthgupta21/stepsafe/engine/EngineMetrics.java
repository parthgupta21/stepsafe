package io.github.parthgupta21.stepsafe.engine;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Duration;
import org.springframework.stereotype.Component;

@Component
class EngineMetrics {

    private final MeterRegistry registry;
    private final Timer pickupDelay;
    private final Counter recoveries;
    private final Counter rejectedWrites;

    EngineMetrics(MeterRegistry registry) {
        this.registry = registry;
        this.pickupDelay = Timer.builder("stepsafe.pickup.delay").publishPercentileHistogram().register(registry);
        this.recoveries = registry.counter("stepsafe.recoveries");
        this.rejectedWrites = registry.counter("stepsafe.rejected.writes");
    }

    void step(String result, Duration duration) {
        registry.timer("stepsafe.steps", "result", result).record(duration);
    }

    void pickedUp(Duration delay) {
        pickupDelay.record(delay);
    }

    void recovered() {
        recoveries.increment();
    }

    void rejectedWrite() {
        rejectedWrites.increment();
    }
}
