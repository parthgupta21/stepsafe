package io.github.parthgupta21.stepsafe;

import io.github.parthgupta21.stepsafe.engine.Decision;
import io.github.parthgupta21.stepsafe.engine.NonRetryableException;
import io.github.parthgupta21.stepsafe.engine.SimulatedCrash;
import io.github.parthgupta21.stepsafe.engine.StepOptions;
import io.github.parthgupta21.stepsafe.engine.Workflow;
import io.github.parthgupta21.stepsafe.engine.WorkflowContext;
import java.io.IOException;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.LinkedHashMap;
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
    static volatile boolean outage;
    private static final StepOptions FAST_RETRY =
            new StepOptions(3, Duration.ofMillis(100), Duration.ofSeconds(1));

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
                    SimulatedCrash.now();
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
                SimulatedCrash.now();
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
                SimulatedCrash.now();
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
    Workflow<?, ?> failsTwice() {
        return new TestWorkflow("fails-twice", (ctx, input) -> ctx.step("call", String.class, FAST_RETRY, key -> {
            count(key);
            if (CALLS.get(key) < 3) {
                throw new IOException("service is down");
            }
            return key;
        }));
    }

    @Bean
    Workflow<?, ?> badStep() {
        return new TestWorkflow("bad-step", (ctx, input) -> ctx.step("call", String.class, FAST_RETRY, key -> {
            count(key);
            return switch (input) {
                case "huge" -> "x".repeat(300_000);
                case "slow" -> {
                    Thread.sleep(10_000);
                    yield "late";
                }
                default -> throw new NonRetryableException("nul \0 and " + input);
            };
        }));
    }

    @Bean
    Workflow<?, ?> oddResults() {
        return new TestWorkflow("odd-results", (ctx, input) -> switch (input) {
            case "error" -> ctx.step("call", String.class, FAST_RETRY, key -> {
                count(key);
                throw new AssertionError("real reason");
            });
            case "nul" -> ctx.step("call", String.class, FAST_RETRY, key -> count(key) + "\0");
            case "unreadable" -> ctx.step("call", Runnable.class, FAST_RETRY, key -> {
                count(key);
                return () -> { };
            }).toString();
            case "bad-name" -> ctx.step("legal/ok", String.class, TestWorkflows::count);
            default -> {
                BigDecimal amount = ctx.step("call", BigDecimal.class, key -> new BigDecimal(input));
                String before = amount.toPlainString();
                ctx.sleep("nap", Duration.ofMillis(100));
                yield before;
            }
        });
    }

    @Bean
    Workflow<?, ?> oneStepPerKey() {
        return new TestWorkflow("one-step-per-key", (ctx, input) -> {
            Map<String, Object> items = new LinkedHashMap<>();
            items.put("bbb", 1);
            items.put("a", 2);
            Map<?, ?> saved = ctx.step("load", Map.class, key -> items);
            for (Object item : saved.keySet()) {
                ctx.step("item-" + item, String.class, TestWorkflows::count);
                ctx.sleep("nap-" + item, Duration.ofMillis(100));
            }
            return "finished";
        });
    }

    @Bean
    Workflow<?, ?> brokenCode() {
        return new TestWorkflow("broken-code", (ctx, input) -> {
            throw new StackOverflowError("real reason");
        });
    }

    @Bean
    Workflow<?, ?> swallowsExceptions() {
        return new TestWorkflow("swallows-exceptions", (ctx, input) -> {
            try {
                ctx.step(changed ? "new-name" : "old-name", String.class, TestWorkflows::count);
            } catch (Exception ignored) {
                count("swallowed");
            }
            if (crash) {
                SimulatedCrash.now();
            }
            return ctx.step("later", String.class, TestWorkflows::count);
        });
    }

    @Bean
    Workflow<?, ?> sleeping() {
        return new TestWorkflow("sleeping", (ctx, input) -> {
            ctx.step("before", String.class, TestWorkflows::count);
            ctx.sleep("nap", Duration.parse(input));
            return ctx.step("after", String.class, TestWorkflows::count);
        });
    }

    @Bean
    Workflow<?, ?> approval() {
        return new TestWorkflow("approval", (ctx, input) -> {
            ctx.step("before", String.class, TestWorkflows::count);
            Decision decision = ctx.waitForApproval("manager-ok");
            return decision.approved() + ":" + decision.comment();
        });
    }

    @Bean
    Workflow<?, ?> failing() {
        return new TestWorkflow("failing", (ctx, input) -> ctx.step("call", String.class, FAST_RETRY, key -> {
            count(key);
            if (outage) {
                throw new IOException("service is down");
            }
            return key;
        }));
    }
}
