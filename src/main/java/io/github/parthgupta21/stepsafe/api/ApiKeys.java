package io.github.parthgupta21.stepsafe.api;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

@Component
@Profile({"api", "dashboard"})
class ApiKeys implements ApplicationRunner {

    private static final int MIN_LENGTH = 32;

    private final JdbcClient jdbc;
    private final String configuredKey;

    ApiKeys(JdbcClient jdbc, @Value("${stepsafe.api-key}") String configuredKey) {
        this.jdbc = jdbc;
        this.configuredKey = configuredKey;
    }

    @Override
    public void run(ApplicationArguments args) {
        if (configuredKey.length() < MIN_LENGTH) {
            throw new IllegalStateException("STEPSAFE_API_KEY must have at least 32 characters");
        }
        String hash = hash(configuredKey);
        jdbc.sql("UPDATE api_key SET revoked_at = now() WHERE from_config AND revoked_at IS NULL AND key_hash <> ?")
                .param(hash).update();
        jdbc.sql("INSERT INTO api_key (key_hash, from_config) VALUES (?, true) ON CONFLICT DO NOTHING")
                .param(hash).update();
        if (!isValid(configuredKey)) {
            throw new IllegalStateException("STEPSAFE_API_KEY was revoked earlier. Set a new key");
        }
    }

    boolean isValid(String key) {
        return jdbc.sql("SELECT count(*) FROM api_key WHERE key_hash = ? AND revoked_at IS NULL")
                .param(hash(key))
                .query(Integer.class)
                .single() == 1;
    }

    static String hash(String key) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(key.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
