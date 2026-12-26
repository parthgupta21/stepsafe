package io.github.parthgupta21.stepsafe;

import static org.awaitility.Awaitility.await;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.SpringBootTest.WebEnvironment;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.testcontainers.postgresql.PostgreSQLContainer;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

@SpringBootTest(webEnvironment = WebEnvironment.RANDOM_PORT)
@Import(TestWorkflows.class)
abstract class IntegrationTest {

    record Response(int status, JsonNode body) {}

    @ServiceConnection
    static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:16");

    static {
        POSTGRES.start();
    }

    private static final HttpClient HTTP = HttpClient.newHttpClient();

    @Autowired JdbcClient jdbc;
    @Autowired JsonMapper json;
    @LocalServerPort int port;

    Response get(String path) throws Exception {
        return send(request(path).GET());
    }

    Response post(String path, String body, String... headers) throws Exception {
        HttpRequest.Builder request = request(path).header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body));
        return send(headers.length == 0 ? request : request.headers(headers));
    }

    Response start(String workflow, String idempotencyKey, String input) throws Exception {
        return post("/v1/workflows/" + workflow + "/runs", input, "Idempotency-Key", idempotencyKey);
    }

    UUID startRun(String workflow, String input) throws Exception {
        return UUID.fromString(start(workflow, UUID.randomUUID().toString(), input).body().get("runId").asString());
    }

    String status(UUID runId) {
        return jdbc.sql("SELECT status FROM workflow_run WHERE id = ?").param(runId).query(String.class).single();
    }

    void awaitStatus(UUID runId, String expected) {
        await().atMost(Duration.ofSeconds(20)).until(() -> status(runId), expected::equals);
    }

    private HttpRequest.Builder request(String path) {
        return HttpRequest.newBuilder(URI.create("http://localhost:" + port + path));
    }

    private Response send(HttpRequest.Builder request) throws Exception {
        HttpResponse<String> response = HTTP.send(request.build(), HttpResponse.BodyHandlers.ofString());
        return new Response(response.statusCode(), json.readTree(response.body()));
    }
}
