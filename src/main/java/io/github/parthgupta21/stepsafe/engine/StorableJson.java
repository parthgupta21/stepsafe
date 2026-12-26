package io.github.parthgupta21.stepsafe.engine;

import java.nio.charset.StandardCharsets;
import java.util.regex.Pattern;
import tools.jackson.databind.JsonNode;

public final class StorableJson {

    private static final int MAX_BYTES = 256 * 1024;
    private static final Pattern NUL = Pattern.compile("(?<!\\\\)(\\\\\\\\)*\\\\u0000");

    private StorableJson() {}

    /** PostgreSQL cannot store a NUL character in jsonb. */
    public static void check(String what, JsonNode value) {
        String text = value.toString();
        if (text.getBytes(StandardCharsets.UTF_8).length > MAX_BYTES) {
            throw new NonRetryableException(what + " is larger than 256 KB. Save the data elsewhere and use a link");
        }
        if (NUL.matcher(text).find()) {
            throw new NonRetryableException(what + " contains a NUL character, which cannot be stored");
        }
    }
}
