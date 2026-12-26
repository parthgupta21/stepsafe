package io.github.parthgupta21.stepsafe;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class ApiKeyTest extends IntegrationTest {

    @ParameterizedTest
    @ValueSource(strings = {"/v1/runs", "//v1/runs", "/v1/runs/", "/v1/./runs", "/%76%31/runs", "/v1/runs;x=1",
            "/V1/RUNS", "/actuator/env", "/error", "/no-such-page"})
    void nothingIsReachableWithoutAKey(String path) throws Exception {
        assertThat(send(request(path).GET()).status()).isIn(400, 401);
    }

    @ParameterizedTest
    @ValueSource(strings = {"wrong", " ", "' OR '1'='1", "test-key-with-at-least-32-character"})
    void wrongKeysAreRejected(String key) throws Exception {
        assertThat(send(request("/v1/runs").header("X-API-Key", key).GET()).status()).isEqualTo(401);
    }

    @Test
    void onlyAHashIsStoredAndARevokedKeyStopsWorking() throws Exception {
        assertThat(jdbc.sql("SELECT key_hash FROM api_key").query(String.class).list())
                .allMatch(hash -> hash.length() == 64 && !hash.contains(API_KEY));
        assertThat(get("/v1/runs/" + UUID.randomUUID()).status()).isEqualTo(404);
        try {
            jdbc.sql("UPDATE api_key SET revoked_at = now()").update();
            assertThat(get("/v1/runs").status()).isEqualTo(401);
        } finally {
            jdbc.sql("UPDATE api_key SET revoked_at = NULL").update();
        }
    }
}
