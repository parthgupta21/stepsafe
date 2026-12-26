package io.github.parthgupta21.stepsafe;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.nio.file.AccessDeniedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Supplier;

public class StepRunner {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final Duration REPLACE_TIMEOUT = Duration.ofSeconds(2);

    private final Path file;
    private final ObjectNode savedResults;
    private final Set<String> namesUsed = new HashSet<>();

    public StepRunner(Path file) throws IOException {
        this.file = file;
        this.savedResults = Files.exists(file)
                ? JSON.readValue(file.toFile(), ObjectNode.class)
                : JSON.createObjectNode();
    }

    public <T> T step(String name, Class<T> resultType, Supplier<T> work) throws IOException {
        if (!namesUsed.add(name)) {
            throw new IllegalArgumentException("Step name used twice in one run: " + name);
        }
        if (savedResults.has(name)) {
            return JSON.treeToValue(savedResults.get(name), resultType);
        }
        T result = work.get();
        savedResults.set(name, JSON.valueToTree(result));
        save();
        return result;
    }

    private void save() throws IOException {
        Path temporary = file.resolveSibling(file.getFileName() + ".tmp");
        JSON.writeValue(temporary.toFile(), savedResults);
        replaceFile(temporary);
    }

    // Windows refuses to replace a file that another program, such as a virus scanner, has open.
    // The lock clears within milliseconds, so failing on the first refusal would lose a finished step.
    private void replaceFile(Path temporary) throws IOException {
        long deadline = System.nanoTime() + REPLACE_TIMEOUT.toNanos();
        while (true) {
            try {
                Files.move(temporary, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
                return;
            } catch (AccessDeniedException e) {
                if (System.nanoTime() > deadline) {
                    throw e;
                }
                LockSupport.parkNanos(Duration.ofMillis(5).toNanos());
            }
        }
    }
}
