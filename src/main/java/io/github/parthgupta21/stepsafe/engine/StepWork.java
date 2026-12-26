package io.github.parthgupta21.stepsafe.engine;

@FunctionalInterface
public interface StepWork<T> {

    T run(String idempotencyKey) throws Exception;
}
