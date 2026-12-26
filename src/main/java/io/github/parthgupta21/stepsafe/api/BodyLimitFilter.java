package io.github.parthgupta21.stepsafe.api;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ReadListener;
import jakarta.servlet.ServletException;
import jakarta.servlet.ServletInputStream;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletRequestWrapper;
import jakarta.servlet.http.HttpServletResponse;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import org.springframework.context.annotation.Profile;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

/**
 * Refuses a large body before it is parsed. Parsed JSON can need many times the memory of its text, so checking
 * the size afterwards lets one request exhaust the heap. Counts bytes because chunked requests declare no length.
 * Only a few bodies are parsed at once, because many bodies under the limit could together exhaust it too.
 */
@Component
@Profile("api")
@Order(ApiKeyFilter.ORDER + 1)
class BodyLimitFilter extends OncePerRequestFilter {

    private static final int MAX_BYTES = 512 * 1024;
    private static final int MAX_PARSED_AT_ONCE = 4;
    private static final int WAIT_SECONDS = 5;

    private final Semaphore parsing = new Semaphore(MAX_PARSED_AT_ONCE);

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        if (request.getContentLengthLong() > MAX_BYTES) {
            refuse(response, 413, "Send at most 512 KB");
            return;
        }
        byte[] body = request.getInputStream().readNBytes(MAX_BYTES + 1);
        if (body.length > MAX_BYTES) {
            refuse(response, 413, "Send at most 512 KB");
            return;
        }
        if (body.length == 0) {
            chain.doFilter(request, response);
            return;
        }
        if (!waitForTurn()) {
            refuse(response, 503, "Too many requests at once. Try again");
            return;
        }
        try {
            chain.doFilter(new BufferedRequest(request, body), response);
        } finally {
            parsing.release();
        }
    }

    private boolean waitForTurn() {
        try {
            return parsing.tryAcquire(WAIT_SECONDS, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private static void refuse(HttpServletResponse response, int status, String detail) throws IOException {
        response.setStatus(status);
        response.setHeader("Connection", "close");
        response.setContentType("application/problem+json");
        response.getWriter().write("{\"title\":\"Request refused\",\"status\":" + status + ",\"detail\":\"" + detail + "\"}");
    }

    private static class BufferedRequest extends HttpServletRequestWrapper {

        private final ByteArrayInputStream body;

        BufferedRequest(HttpServletRequest request, byte[] body) {
            super(request);
            this.body = new ByteArrayInputStream(body);
        }

        @Override
        public ServletInputStream getInputStream() {
            return new ServletInputStream() {

                @Override
                public int read() {
                    return body.read();
                }

                @Override
                public int read(byte[] target, int offset, int length) {
                    return body.read(target, offset, length);
                }

                @Override
                public boolean isFinished() {
                    return body.available() == 0;
                }

                @Override
                public boolean isReady() {
                    return true;
                }

                @Override
                public void setReadListener(ReadListener listener) {
                    throw new UnsupportedOperationException();
                }
            };
        }
    }
}
