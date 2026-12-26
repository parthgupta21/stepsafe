package io.github.parthgupta21.stepsafe.demo;

import java.time.Duration;
import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

/** Stands in for outside services. Like a real one, it counts every call and has one effect per idempotency key. */
@Component
@Profile("demo")
class FakeServices {

    private final JdbcClient jdbc;

    FakeServices(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    String call(String idempotencyKey, Duration duration, String result) throws InterruptedException {
        jdbc.sql("""
                INSERT INTO demo_effect (idempotency_key) VALUES (?)
                ON CONFLICT (idempotency_key) DO UPDATE SET calls = demo_effect.calls + 1
                """).param(idempotencyKey).update();
        Thread.sleep(duration);
        return result;
    }
}
