package com.connectdevkit.examples.http;

import com.connectdevkit.sdk.annotation.KafkaSinkConnector;
import com.connectdevkit.sdk.config.ConfigDefinition;
import com.connectdevkit.sdk.core.SinkConnectorBase;
import org.apache.kafka.connect.connector.Task;

import java.util.List;

/**
 * Example Kafka Connect sink connector that forwards records to an HTTP endpoint.
 *
 * <p>Each Kafka record value is sent as the HTTP request body. Supports basic
 * authentication, configurable timeout, and simple retry logic.
 *
 * <p>Configuration example:
 * <pre>
 * connector.class=com.connectdevkit.examples.http.HttpSinkConnector
 * topics=events
 * http.url=https://api.example.com/ingest
 * http.method=POST
 * http.auth.username=myuser
 * http.auth.password=secret
 * http.timeout.ms=10000
 * http.max.retries=3
 * </pre>
 */
@KafkaSinkConnector(name = "http-sink", version = "1.0.0")
public class HttpSinkConnector extends SinkConnectorBase {

    static final String HTTP_URL_CONFIG = "http.url";
    static final String HTTP_METHOD_CONFIG = "http.method";
    static final String HTTP_AUTH_USERNAME_CONFIG = "http.auth.username";
    static final String HTTP_AUTH_PASSWORD_CONFIG = "http.auth.password";
    static final String HTTP_TIMEOUT_MS_CONFIG = "http.timeout.ms";
    static final String HTTP_MAX_RETRIES_CONFIG = "http.max.retries";
    static final String HTTP_RETRY_BACKOFF_MS_CONFIG = "http.retry.backoff.ms";
    static final String HTTP_HEADERS_CONFIG = "http.headers";
    static final String HTTP_BATCH_SIZE_CONFIG = "http.batch.size";

    @Override
    protected Class<? extends Task> taskClass() {
        return HttpSinkTask.class;
    }

    @Override
    protected List<ConfigDefinition> configDefinitions() {
        return List.of(
            ConfigDefinition.required(HTTP_URL_CONFIG, ConfigDefinition.Type.STRING,
                "Target HTTP endpoint URL"),
            ConfigDefinition.optional(HTTP_METHOD_CONFIG, ConfigDefinition.Type.STRING,
                "POST", "HTTP method (POST, PUT, PATCH)"),
            ConfigDefinition.optional(HTTP_AUTH_USERNAME_CONFIG, ConfigDefinition.Type.STRING,
                "", "Basic auth username (leave empty to disable)"),
            ConfigDefinition.optional(HTTP_AUTH_PASSWORD_CONFIG, ConfigDefinition.Type.PASSWORD,
                "", "Basic auth password"),
            ConfigDefinition.optional(HTTP_TIMEOUT_MS_CONFIG, ConfigDefinition.Type.INT,
                10_000, "HTTP request timeout in milliseconds"),
            ConfigDefinition.optional(HTTP_MAX_RETRIES_CONFIG, ConfigDefinition.Type.INT,
                3, "Maximum number of retries on HTTP 5xx errors"),
            ConfigDefinition.optional(HTTP_RETRY_BACKOFF_MS_CONFIG, ConfigDefinition.Type.INT,
                1_000, "Backoff between retries in milliseconds"),
            ConfigDefinition.optional(HTTP_HEADERS_CONFIG, ConfigDefinition.Type.STRING,
                "", "Additional headers as comma-separated key:value pairs (e.g. X-Api-Key:abc,Accept:application/json)"),
            ConfigDefinition.optional(HTTP_BATCH_SIZE_CONFIG, ConfigDefinition.Type.INT,
                1, "Number of records to batch into a single HTTP request (1 = one request per record)")
        );
    }
}
