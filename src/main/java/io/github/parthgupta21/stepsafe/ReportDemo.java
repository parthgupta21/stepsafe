package io.github.parthgupta21.stepsafe;

import java.io.IOException;
import java.nio.file.Path;
import java.util.function.Supplier;

public class ReportDemo {

    public static void main(String[] args) throws IOException {
        String crashAfter = args.length > 0 ? args[0] : "";
        StepRunner runner = new StepRunner(Path.of("run.json"));

        String links = runner.step("search", String.class, announce("search", () -> "10 links"));
        crashIf(crashAfter.equals("search"));

        String report = runner.step("summarize", String.class, announce("summarize", () -> "Report from " + links));
        crashIf(crashAfter.equals("summarize"));

        runner.step("email", String.class, announce("email", () -> "Sent: " + report));
        System.out.println("done");
    }

    private static <T> Supplier<T> announce(String name, Supplier<T> work) {
        return () -> {
            System.out.println("running " + name);
            return work.get();
        };
    }

    private static void crashIf(boolean crash) {
        if (crash) {
            Runtime.getRuntime().halt(1);
        }
    }
}
