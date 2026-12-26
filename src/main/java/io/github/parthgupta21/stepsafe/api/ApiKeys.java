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
    private final String firstKey;

    ApiKeys(JdbcClient jdbc, @Value("${stepsafe.api-key}") String firstKey) {
        this.jdbc = jdbc;
        this.firstKey = firstKey;
    }

    @Override
    public void run(ApplicationArguments args) {
        if (firstKey.length() < MIN_LENGTH) {
            throw new IllegalStateException("STEPSAFE_API_KEY must have at least 32 characters");
        }
        jdbc.sql("INSERT INTO api_key (key_hash) VALUES (?) ON CONFLICT DO NOTHING").param(hash(firstKey)).update();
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
