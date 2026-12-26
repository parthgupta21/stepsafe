package io.github.parthgupta21.stepsafe.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.parthgupta21.stepsafe.IntegrationTest;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

class KeyRotationTest extends IntegrationTest {

    private static final String OLD = "first-key-with-at-least-32-characters";
    private static final String NEW = "second-key-with-at-least-32-characters";

    @Autowired ApiKeys original;

    @Test
    void changingTheConfiguredKeyRevokesTheOldOne() {
        try {
            new ApiKeys(jdbc, OLD).run(null);
            ApiKeys rotated = new ApiKeys(jdbc, NEW);
            rotated.run(null);

            assertThat(rotated.isValid(NEW)).isTrue();
            assertThat(rotated.isValid(OLD)).isFalse();
            assertThatThrownBy(() -> new ApiKeys(jdbc, OLD).run(null)).hasMessageContaining("revoked earlier");
        } finally {
            jdbc.sql("DELETE FROM api_key").update();
            original.run(null);
        }
    }

    @Test
    void shortKeyStopsTheApplication() {
        assertThatThrownBy(() -> new ApiKeys(jdbc, "").run(null)).hasMessageContaining("32 characters");
    }
}
