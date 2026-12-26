package io.github.parthgupta21.stepsafe;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.test.context.ActiveProfiles;

@ActiveProfiles(profiles = "api", inheritProfiles = false)
class WorkerCrashTest extends IntegrationTest {

    private static final Duration LEASE = Duration.ofSeconds(3);

    @TempDir Path logs;
    private final List<Process> workers = new ArrayList<>();

    @BeforeEach
    void createEffects() {
        jdbc.sql("DROP TABLE IF EXISTS effect, gate").update();
        jdbc.sql("CREATE TABLE effect (key text NOT NULL)").update();
        jdbc.sql("CREATE TABLE gate (open boolean NOT NULL)").update();
        jdbc.sql("INSERT INTO gate VALUES (false)").update();
        jdbc.sql("DELETE FROM workflow_run").update();
    }

    @AfterEach
    void stopWorkers() throws Exception {
        for (Process worker : workers) {
            worker.destroyForcibly().waitFor();
        }
    }

    @ParameterizedTest
    @CsvSource({"before-call, 1", "after-call, 2", "after-save, 1"})
    void anotherWorkerFinishesTheRun(String killAt, int callsToStepTwo) throws Exception {
        Process first = startWorker("--kill-at=" + killAt);
        UUID run = startRun("three-effects", "\"x\"");
        await().atMost(Duration.ofSeconds(20)).until(() -> effects(run, "one") == 1);
        startWorker();

        jdbc.sql("UPDATE gate SET open = true").update();
        assertThat(first.waitFor(10, TimeUnit.SECONDS)).isTrue();
        assertThat(first.exitValue()).isEqualTo(9);

        assertThat(status(run)).isEqualTo("RUNNING");
        await().atMost(LEASE.plusSeconds(3)).until(() -> status(run).equals("COMPLETED"));
        assertThat(effects(run, "one")).isEqualTo(1);
        assertThat(effects(run, "two")).isEqualTo(callsToStepTwo);
        assertThat(effects(run, "three")).isEqualTo(1);
    }

    @Test
    void runMovesOnWhenItsWorkerIsKilledDuringAStep() throws Exception {
        Process first = startWorker();
        UUID run = startRun("three-effects", "\"x\"");
        await().atMost(Duration.ofSeconds(20)).until(() -> effects(run, "one") == 1);
        startWorker();

        first.destroyForcibly().waitFor();
        jdbc.sql("UPDATE gate SET open = true").update();

        await().atMost(LEASE.plusSeconds(3)).until(() -> status(run).equals("COMPLETED"));
        assertThat(effects(run, "one")).isEqualTo(2);
        assertThat(effects(run, "two")).isEqualTo(1);
    }

    @Test
    void waitsSurviveLosingEveryWorker() throws Exception {
        Process only = startWorker();
        UUID sleeping = startRun("sleeping", "\"PT5S\"");
        UUID approval = startRun("approval", "\"x\"");
        awaitStatus(approval, "WAITING");
        await().until(() -> savedStep(sleeping, "nap"));
        only.destroyForcibly().waitFor();

        assertThat(post("/v1/runs/" + approval + "/approvals/manager-ok", "{\"approved\": true}").status()).isEqualTo(200);
        assertThat(status(approval)).isEqualTo("READY");
        startWorker();

        awaitStatus(approval, "COMPLETED");
        awaitStatus(sleeping, "COMPLETED");
    }

    private boolean savedStep(UUID run, String step) {
        return jdbc.sql("SELECT count(*) FROM workflow_step WHERE run_id = ? AND name = ?")
                .param(run).param(step).query(Integer.class).single() == 1;
    }

    private Process startWorker(String... extraArguments) throws Exception {
        File log = Files.createTempFile(logs, "worker", ".log").toFile();
        List<String> command = new ArrayList<>(List.of(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp", System.getProperty("java.class.path"), StepSafeApplication.class.getName(),
                "--spring.profiles.active=worker", "--server.port=0", "--management.server.port=0",
                "--spring.main.sources=" + TestWorkflows.class.getName(),
                "--stepsafe.worker.lease=" + LEASE.toMillis() + "ms"));
        command.addAll(List.of(extraArguments));
        ProcessBuilder builder = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(log);
        builder.environment().put("DB_URL", POSTGRES.getJdbcUrl());
        builder.environment().put("DB_USER", POSTGRES.getUsername());
        builder.environment().put("DB_PASSWORD", POSTGRES.getPassword());
        Process worker = builder.start();
        workers.add(worker);
        await().atMost(Duration.ofSeconds(30)).until(() -> Files.readString(log.toPath()).contains("Started StepSafe"));
        return worker;
    }

    private int effects(UUID run, String step) {
        return jdbc.sql("SELECT count(*) FROM effect WHERE key = ?")
                .param(run + ":" + step).query(Integer.class).single();
    }
}
