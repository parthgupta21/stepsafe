package io.github.parthgupta21.stepsafe.engine;

public class NonDeterministicWorkflowException extends RuntimeException {

    NonDeterministicWorkflowException(int position, String saved, String actual) {
        super("Step " + position + " was saved as '" + saved + "' but the workflow now has '" + actual + "'");
    }
}
