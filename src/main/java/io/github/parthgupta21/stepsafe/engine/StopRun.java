package io.github.parthgupta21.stepsafe.engine;

/** An Error, so that a workflow's own "catch (Exception e)" cannot hide it and keep running. */
class StopRun extends Error {

    StopRun(String reason) {
        super(reason, null, false, false);
    }
}
