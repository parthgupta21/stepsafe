package io.github.parthgupta21.stepsafe.engine;

public class NonRetryableException extends RuntimeException {

    public NonRetryableException(String message) {
        super(message);
    }
}
