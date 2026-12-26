package io.github.parthgupta21.stepsafe.worker;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

@ConfigurationProperties("stepsafe.worker")
record WorkerProperties(
        @DefaultValue("50") int threads,
        @DefaultValue("30s") Duration lease,
        @DefaultValue("500ms") Duration poll,
        @DefaultValue("20s") Duration shutdownWait,
        @DefaultValue("7d") Duration retention) {}
