package io.github.parthgupta21.stepsafe;

import io.github.parthgupta21.stepsafe.engine.Workflow;
import io.github.parthgupta21.stepsafe.engine.WorkflowContext;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiFunction;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.simple.JdbcClient;

@TestConfiguration
class TestWorkflows {

    static final Map<String, Integer> CALLS = new ConcurrentHashMap<>();
    static volatile boolean crash;
    static volatile boolean changed;

    record TestWorkflow(String name, BiFunction<WorkflowContext, String, String> body)
            implements Workflow<String, String> {

        @Override
        public Class<String> inputType() {
            return String.class;
        }

        @Override
        public String run(WorkflowContext ctx, String input) {
            return body.apply(ctx, input);
        }
    }

    static String count(String key) {
        CALLS.merge(key, 1, Integer::sum);
        return key;
    }

    @Bean
    Workflow<?, ?> twentySteps() {
        return new TestWorkflow("twenty-steps", (ctx, input) -> {
            for (int i = 1; i <= 20; i++) {
                ctx.step("step-" + i, String.class, TestWorkflows::count);
                if (i == 10 && crash) {
                    throw new Error("simulated crash");
                }
            }
            return "finished";
        });
    }

    @Bean
    Workflow<?, ?> renamedStep() {
        return new TestWorkflow("renamed-step", (ctx, input) -> {
            ctx.step(changed ? "new-name" : "old-name", String.class, TestWorkflows::count);
            if (crash) {
                throw new Error("simulated crash");
            }
            return "finished";
        });
    }

    @Bean
    Workflow<?, ?> removedStep() {
        return new TestWorkflow("removed-step", (ctx, input) -> {
            if (!changed) {
                ctx.step("removed", String.class, TestWorkflows::count);
            }
            if (crash) {
                throw new Error("simulated crash");
            }
            return "finished";
        });
    }

    @Bean
    Workflow<?, ?> threeEffects(JdbcClient jdbc, @Value("${kill-at:nowhere}") String killAt) {
        return new TestWorkflow("three-effects", (ctx, input) -> {
            ctx.step("one", String.class, key -> {
                recordEffect(jdbc, key);
                while (!jdbc.sql("SELECT open FROM gate").query(Boolean.class).single()) {
                    Thread.sleep(20);
                }
                return key;
            });
            ctx.step("two", String.class, key -> {
                killIf(killAt.equals("before-call"));
                recordEffect(jdbc, key);
                killIf(killAt.equals("after-call"));
                return key;
            });
            killIf(killAt.equals("after-save"));
            return ctx.step("three", String.class, key -> recordEffect(jdbc, key));
        });
    }

    private static String recordEffect(JdbcClient jdbc, String key) {
        jdbc.sql("INSERT INTO effect (key) VALUES (?)").param(key).update();
        return key;
    }

    private static void killIf(boolean kill) {
        if (kill) {
            Runtime.getRuntime().halt(9);
        }
    }

    @Bean
    Workflow<?, ?> failing() {
        return new TestWorkflow("failing", (ctx, input) -> ctx.step("call", String.class, key -> {
            throw new java.io.IOException("service is down");
        }));
    }
}
