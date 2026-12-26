package io.github.parthgupta21.stepsafe.engine;

import java.time.Duration;
import java.util.concurrent.ThreadLocalRandom;

public record StepOptions(int maxAttempts, Duration firstDelay, Duration timeout) {

    static final StepOptions DEFAULT = new StepOptions(5, Duration.ofSeconds(2), Duration.ofSeconds(60));
    private static final Duration LONGEST_DELAY = Duration.ofMinutes(5);

    Duration delayAfter(int attempt) {
        double doubled = firstDelay.toMillis() * Math.pow(2, attempt - 1);
        double capped = Math.min(doubled, LONGEST_DELAY.toMillis());
        return Duration.ofMillis((long) (capped * ThreadLocalRandom.current().nextDouble(0.5, 1)));
    }
}
