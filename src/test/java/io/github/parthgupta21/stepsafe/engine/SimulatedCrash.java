package io.github.parthgupta21.stepsafe.engine;

public final class SimulatedCrash {

    private SimulatedCrash() {}

    /** The worker drops the run without saving anything, as if its process had died. */
    public static void now() {
        throw new StopRun("Simulated crash");
    }
}
