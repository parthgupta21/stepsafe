package io.github.parthgupta21.stepsafe;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import org.junit.jupiter.api.Test;

class SecurityHeadersTest extends IntegrationTest {

    private static final HttpClient HTTP = HttpClient.newHttpClient();

    @Test
    void everyAnswerCarriesTheSecurityHeaders() throws Exception {
        assertHeaders(send("/v1/runs", API_KEY));
        assertHeaders(send("/", API_KEY));
        assertHeaders(send("/v1/runs", "wrong"));
    }

    private HttpResponse<Void> send(String path, String key) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
                .header("X-API-Key", key).GET().build();
        return HTTP.send(request, HttpResponse.BodyHandlers.discarding());
    }

    private void assertHeaders(HttpResponse<Void> response) {
        assertThat(response.headers().firstValue("X-Content-Type-Options")).hasValue("nosniff");
        assertThat(response.headers().firstValue("X-Frame-Options")).hasValue("DENY");
        assertThat(response.headers().firstValue("Content-Security-Policy")).hasValue("frame-ancestors 'none'");
    }
}
