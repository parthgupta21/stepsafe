package io.github.parthgupta21.stepsafe.events;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

record RunEvent(UUID eventId, String type, int version, UUID runId, String step, Integer attempt, Instant occurredAt) {

    static final String TOPIC = "stepsafe.run-events";
    static final String DEAD_LETTER_TOPIC = TOPIC + ".dlq";

    RunEvent {
        Objects.requireNonNull(eventId);
        Objects.requireNonNull(type);
        Objects.requireNonNull(runId);
        Objects.requireNonNull(occurredAt);
    }
}
