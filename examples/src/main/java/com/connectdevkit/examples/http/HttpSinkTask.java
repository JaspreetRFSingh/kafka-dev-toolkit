package com.connectdevkit.examples.http;

import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.sink.SinkRecord;
import org.apache.kafka.connect.sink.SinkTask;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Sink task that forwards each Kafka record to an HTTP endpoint.
 *
 * <p>Records are sent individually (batch.size=1) or batched into a JSON array
 * (batch.size > 1). Retries on HTTP 5xx responses with configurable backoff.
 */
public class HttpSinkTask extends SinkTask {

    private static final Logger log = LoggerFactory.getLogger(HttpSinkTask.class);

    private String url;
    private String method;
    private String authHeader;
    private int timeoutMs;
    private int maxRetries;
    private int retryBackoffMs;
    private int batchSize;
    private Map<String, String> extraHeaders;

    private HttpClient httpClient;

    @Override
    public String version() {
        return "1.0.0";
    }

    @Override
    public void start(Map<String, String> config) {
        url          = config.get(HttpSinkConnector.HTTP_URL_CONFIG);
        method       = config.getOrDefault(HttpSinkConnector.HTTP_METHOD_CONFIG, "POST").toUpperCase();
        timeoutMs    = Integer.parseInt(config.getOrDefault(HttpSinkConnector.HTTP_TIMEOUT_MS_CONFIG, "10000"));
        maxRetries   = Integer.parseInt(config.getOrDefault(HttpSinkConnector.HTTP_MAX_RETRIES_CONFIG, "3"));
        retryBackoffMs = Integer.parseInt(config.getOrDefault(HttpSinkConnector.HTTP_RETRY_BACKOFF_MS_CONFIG, "1000"));
        batchSize    = Integer.parseInt(config.getOrDefault(HttpSinkConnector.HTTP_BATCH_SIZE_CONFIG, "1"));

        // Build basic auth header
        String username = config.getOrDefault(HttpSinkConnector.HTTP_AUTH_USERNAME_CONFIG, "");
        String password = config.getOrDefault(HttpSinkConnector.HTTP_AUTH_PASSWORD_CONFIG, "");
        if (!username.isBlank()) {
            String credentials = username + ":" + password;
            authHeader = "Basic " + Base64.getEncoder()
                    .encodeToString(credentials.getBytes(StandardCharsets.UTF_8));
        }

        // Parse extra headers
        extraHeaders = new LinkedHashMap<>();
        String headersConfig = config.getOrDefault(HttpSinkConnector.HTTP_HEADERS_CONFIG, "");
        if (!headersConfig.isBlank()) {
            for (String part : headersConfig.split(",")) {
                int colonIdx = part.indexOf(':');
                if (colonIdx > 0) {
                    extraHeaders.put(part.substring(0, colonIdx).trim(),
                            part.substring(colonIdx + 1).trim());
                }
            }
        }

        httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofMillis(timeoutMs))
                .build();

        log.info("HttpSinkTask started: url={}, method={}, batchSize={}", url, method, batchSize);
    }

    @Override
    public void put(Collection<SinkRecord> records) {
        if (records.isEmpty()) return;

        List<SinkRecord> batch = new ArrayList<>();
        for (SinkRecord record : records) {
            batch.add(record);
            if (batch.size() >= batchSize) {
                sendBatch(batch);
                batch.clear();
            }
        }
        if (!batch.isEmpty()) {
            sendBatch(batch);
        }
    }

    @Override
    public void flush(Map<TopicPartition, OffsetAndMetadata> currentOffsets) {
        // HTTP requests are sent synchronously in put(), nothing extra needed here
    }

    @Override
    public void stop() {
        log.info("HttpSinkTask stopped");
    }

    private void sendBatch(List<SinkRecord> records) {
        String body = buildRequestBody(records);
        sendWithRetry(body, 0);
    }

    private String buildRequestBody(List<SinkRecord> records) {
        if (records.size() == 1) {
            Object value = records.get(0).value();
            return value != null ? value.toString() : "null";
        }
        // Wrap multiple records in a JSON array
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < records.size(); i++) {
            if (i > 0) sb.append(",");
            Object value = records.get(i).value();
            sb.append(value != null ? value.toString() : "null");
        }
        sb.append("]");
        return sb.toString();
    }

    private void sendWithRetry(String body, int attempt) {
        try {
            HttpRequest.Builder reqBuilder = HttpRequest.newBuilder()
                    .uri(URI.create(url))
                    .timeout(Duration.ofMillis(timeoutMs))
                    .header("Content-Type", "application/json");

            if (authHeader != null) {
                reqBuilder.header("Authorization", authHeader);
            }
            extraHeaders.forEach(reqBuilder::header);

            HttpRequest.BodyPublisher bodyPublisher = HttpRequest.BodyPublishers.ofString(body);
            HttpRequest request = switch (method) {
                case "PUT"   -> reqBuilder.PUT(bodyPublisher).build();
                case "PATCH" -> reqBuilder.method("PATCH", bodyPublisher).build();
                default      -> reqBuilder.POST(bodyPublisher).build();
            };

            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
            int status = response.statusCode();

            if (status >= 200 && status < 300) {
                log.debug("HTTP {} → {}", method, status);
                return;
            }

            if (status >= 500 && attempt < maxRetries) {
                log.warn("HTTP {} returned {}, retrying (attempt {}/{})", method, status, attempt + 1, maxRetries);
                Thread.sleep(retryBackoffMs * (long) Math.pow(2, attempt));
                sendWithRetry(body, attempt + 1);
                return;
            }

            throw new RuntimeException(String.format(
                    "HTTP %s to %s returned %d: %s", method, url, status, response.body()));

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted while sending HTTP request", e);
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            if (attempt < maxRetries) {
                log.warn("HTTP {} failed with {}, retrying (attempt {}/{})",
                        method, e.getMessage(), attempt + 1, maxRetries);
                try { Thread.sleep(retryBackoffMs); } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                }
                sendWithRetry(body, attempt + 1);
            } else {
                throw new RuntimeException("HTTP request failed after " + maxRetries + " retries", e);
            }
        }
    }
}
