package io.github.parthgupta21.stepsafe.engine;

public class StepFailedException extends RuntimeException {

    StepFailedException(String step, Exception cause) {
        super("Step '" + step + "' failed: " + cause, cause);
    }
}
