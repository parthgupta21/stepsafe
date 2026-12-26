package io.github.parthgupta21.stepsafe.engine;

/** Fails the run. An Error, so that a workflow's own "catch (Exception e)" cannot hide it and run later steps. */
class EngineFailure extends Error {

    EngineFailure(String message) {
        super(message);
    }

    static EngineFailure changedSteps(SavedStep saved, String actual) {
        return new EngineFailure("Non-deterministic workflow: step " + saved.position() + " was saved as '"
                + saved.name() + "' but the workflow now has '" + actual + "'");
    }

    @Override
    public String toString() {
        return getMessage();
    }
}
