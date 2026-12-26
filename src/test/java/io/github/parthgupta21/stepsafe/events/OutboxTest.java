package io.github.parthgupta21.stepsafe.events;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.github.parthgupta21.stepsafe.IntegrationTest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.apache.kafka.clients.consumer.Consumer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.context.ActiveProfiles;
import org.testcontainers.kafka.KafkaContainer;
import tools.jackson.databind.JsonNode;

@ActiveProfiles(profiles = {"api", "worker", "publisher", "dashboard"}, inheritProfiles = false)
class OutboxTest extends IntegrationTest {

    @ServiceConnection
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka-native:4.1.0");

    static {
        KAFKA.start();
    }

    @Autowired OutboxPublisher publisher;
    @Autowired KafkaTemplate<String, String> kafka;
    @Autowired ConsumerFactory<String, String> consumers;

    @BeforeEach
    void waitForEventsOfOtherTests() {
        await().atMost(Duration.ofSeconds(90)).until(() -> jdbc.sql(
                "SELECT (SELECT count(*) FROM outbox_event) = (SELECT count(*) FROM dashboard_event)")
                .query(Boolean.class).single());
    }

    @Test
    void consumersSeeEveryEventOfARunInOrder() throws Exception {
        UUID run = startRun("approval", "\"x\"");
        awaitStatus(run, "WAITING");
        post("/v1/runs/" + run + "/approvals/manager-ok", "{\"approved\": true}");
        awaitStatus(run, "COMPLETED");

        awaitEvents(run, List.of("RunStarted", "StepCompleted:before", "RunWaiting:manager-ok",
                "StepCompleted:manager-ok", "RunCompleted"));
    }

    @Test
    void nothingIsLostOrReorderedWhenKafkaStops() throws Exception {
        List<UUID> runs = new ArrayList<>();
        KAFKA.getDockerClient().pauseContainerCmd(KAFKA.getContainerId()).exec();
        try {
            for (int i = 0; i < 20; i++) {
                runs.add(startRun("twenty-steps", "\"x\""));
            }
            runs.forEach(run -> awaitStatus(run, "COMPLETED"));
            Thread.sleep(15_000);
            assertThat(unsent()).isGreaterThanOrEqualTo(20 * 22);
        } finally {
            KAFKA.getDockerClient().unpauseContainerCmd(KAFKA.getContainerId()).exec();
        }

        List<String> expected = new ArrayList<>(List.of("RunStarted"));
        for (int i = 1; i <= 20; i++) {
            expected.add("StepCompleted:step-" + i);
        }
        expected.add("RunCompleted");
        runs.forEach(run -> awaitEvents(run, expected));
        assertThat(unsent()).isZero();
    }

    @Test
    void repeatedEventsAreIgnored() throws Exception {
        UUID run = startRun("twenty-steps", "\"x\"");
        awaitStatus(run, "COMPLETED");
        await().until(() -> events(run).size() == 22);
        List<String> before = events(run);

        jdbc.sql("UPDATE outbox_event SET published_at = NULL WHERE run_id = ?").param(run).update();
        await().until(() -> unsent() == 0);
        Thread.sleep(1000);

        assertThat(events(run)).isEqualTo(before);
    }

    @Test
    void unreadableMessageDoesNotBlockLaterEvents() throws Exception {
        UUID run = startRun("approval", "\"x\"");
        awaitStatus(run, "WAITING");
        kafka.executeInTransaction(producer -> producer.send(RunEvent.TOPIC, run.toString(), "not json"));

        post("/v1/runs/" + run + "/cancel", "");

        awaitEvents(run, List.of("RunStarted", "StepCompleted:before", "RunWaiting:manager-ok", "RunCancelled"));
        try (Consumer<String, String> deadLetters = consumers.createConsumer("dead-letter-test", "")) {
            deadLetters.subscribe(List.of(RunEvent.DEAD_LETTER_TOPIC));
            assertThat(KafkaTestUtils.getSingleRecord(deadLetters, RunEvent.DEAD_LETTER_TOPIC).value())
                    .isEqualTo("not json");
        }
    }

    @Test
    void dashboardShowsProgress() throws Exception {
        UUID run = startRun("twenty-steps", "\"x\"");
        await().atMost(Duration.ofSeconds(20)).until(() -> events(run).size() == 22);

        JsonNode row = get("/v1/dashboard").body().valueStream()
                .filter(r -> r.get("runId").asString().equals(run.toString())).findFirst().orElseThrow();
        assertThat(row.get("lastEvent").asString()).isEqualTo("RunCompleted");
        assertThat(row.get("stepsCompleted").asInt()).isEqualTo(20);
    }

    private void awaitEvents(UUID run, List<String> expected) {
        await().atMost(Duration.ofSeconds(40)).untilAsserted(() -> assertThat(events(run)).isEqualTo(expected));
    }

    private List<String> events(UUID run) {
        return jdbc.sql("""
                SELECT type || coalesce(':' || step, '') FROM dashboard_event WHERE run_id = ? ORDER BY received_id
                """).param(run).query(String.class).list();
    }

    private int unsent() {
        return jdbc.sql("SELECT count(*) FROM outbox_event WHERE published_at IS NULL")
                .query(Integer.class).single();
    }
}
