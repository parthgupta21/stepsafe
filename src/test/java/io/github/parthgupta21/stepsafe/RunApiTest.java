package io.github.parthgupta21.stepsafe;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.ByteArrayInputStream;
import java.net.Socket;
import java.net.http.HttpRequest;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class RunApiTest extends IntegrationTest {

    private static final String INPUT = "{\"topic\": \"buses\", \"email\": \"a@example.com\"}";

    @Test
    void startedRunCompletesAndShowsItsSteps() throws Exception {
        Response started = start("research-report", UUID.randomUUID().toString(), INPUT);
        assertThat(started.status()).isEqualTo(201);
        UUID run = UUID.fromString(started.body().get("runId").asString());

        awaitStatus(run, "WAITING");
        assertThat(post("/v1/runs/" + run + "/approvals/manager-ok", "{\"approved\": true}").status()).isEqualTo(200);
        awaitStatus(run, "COMPLETED");

        Response view = get("/v1/runs/" + run);
        assertThat(view.body().get("steps").findValuesAsString("name")).containsExactly("search", "summarize", "manager-ok", "email");
        assertThat(view.body().get("output").asString()).contains("buses", "a@example.com");
    }

    @Test
    void hundredIdenticalStartsCreateOneRun() throws Exception {
        String key = UUID.randomUUID().toString();
        Callable<Response> request = () -> start("research-report", key, INPUT);
        try (ExecutorService pool = Executors.newFixedThreadPool(20)) {
            List<Response> responses = new ArrayList<>();
            for (Future<Response> f : pool.invokeAll(IntStream.range(0, 100).mapToObj(i -> request).toList())) {
                responses.add(f.get());
            }
            assertThat(responses.stream().map(r -> r.body().get("runId").asString()).distinct()).hasSize(1);
            assertThat(responses.stream().collect(Collectors.groupingBy(Response::status, Collectors.counting())))
                    .containsEntry(201, 1L).containsEntry(200, 99L);
        }
    }

    @Test
    void sameKeyWithDifferentInputIsRejected() throws Exception {
        String key = UUID.randomUUID().toString();
        start("research-report", key, INPUT);

        assertThat(start("research-report", key, INPUT.replace("buses", "trains")).status()).isEqualTo(409);
    }

    @ParameterizedTest
    @ValueSource(strings = {"{\"topic\": \"x\", \"email\": \"y\", \"n\": 1e200000}", "null", "[]", "{}", "{\"topic\": \"x\"}", "not json", "",
            "{\"topic\": \"nul \\u0000 byte\", \"email\": \"a@example.com\"}"})
    void badInputIsRejected(String input) throws Exception {
        assertThat(start("research-report", UUID.randomUUID().toString(), input).status()).isEqualTo(400);
    }

    @Test
    void onlyRealNulCharactersAndHugeInputsAreRejected() throws Exception {
        String topic = "{\"topic\": \"%s\", \"email\": \"a@example.com\"}";
        assertThat(start("research-report", UUID.randomUUID().toString(), topic.formatted("a \\\\u0000 b")).status())
                .isEqualTo(201);
        assertThat(start("research-report", UUID.randomUUID().toString(), topic.formatted("x".repeat(300_000))).status())
                .isEqualTo(400);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void largeBodyIsRefusedBeforeItIsParsed(boolean lengthDeclared) throws Exception {
        byte[] tooLarge = ("{\"topic\": [" + "1,".repeat(300_000)).getBytes();
        HttpRequest.BodyPublisher body = lengthDeclared
                ? HttpRequest.BodyPublishers.ofByteArray(tooLarge)
                : HttpRequest.BodyPublishers.ofInputStream(() -> new ByteArrayInputStream(tooLarge));

        assertThat(sendLarge(body, API_KEY)).isEqualTo(413);
        assertThat(sendLarge(body, "wrong")).isEqualTo(401);
    }

    private int sendLarge(HttpRequest.BodyPublisher body, String key) throws Exception {
        return send(request("/v1/workflows/research-report/runs").header("X-API-Key", key)
                .header("Content-Type", "application/json").header("Idempotency-Key", "large").POST(body)).status();
    }

    @ParameterizedTest
    @ValueSource(strings = {"POST", "PUT", "PATCH", "DELETE"})
    void missingKeyIsRefusedWithoutReadingTheBody(String method) throws Exception {
        try (Socket socket = new Socket("localhost", port)) {
            socket.setSoTimeout(5000);
            // The body is announced but never sent, so an answer proves that nothing waited for it.
            socket.getOutputStream().write((method + " /v1/runs HTTP/1.1\r\nHost: localhost\r\nContent-Length: 50000000\r\n"
                    + "Content-Type: application/x-www-form-urlencoded\r\n\r\n").getBytes());

            assertThat(new String(socket.getInputStream().readNBytes(12))).isEqualTo("HTTP/1.1 401");
        }
    }

    @Test
    void badKeysAndPathsAreRejected() throws Exception {
        assertThat(post("/v1/workflows/research-report/runs", INPUT).status()).isEqualTo(400);
        assertThat(start("research-report", "  ", INPUT).status()).isEqualTo(400);
        assertThat(start("research-report", "k".repeat(201), INPUT).status()).isEqualTo(400);
        assertThat(start("no-such-workflow", "k", INPUT).status()).isEqualTo(404);
        assertThat(get("/v1/runs/" + UUID.randomUUID()).status()).isEqualTo(404);
        assertThat(get("/v1/runs/not-a-uuid").status()).isEqualTo(400);
    }
}
