package com.connectdevkit.testkit;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Manages a full Kafka Connect test cluster (embedded Kafka + Connect worker).
 *
 * <p>The embedded Connect worker is started as a child process using
 * {@code connect-standalone.sh} found on {@code KAFKA_HOME/bin} or on the
 * system PATH. It communicates with the worker via the Kafka Connect REST API.
 *
 * <pre>{@code
 * ConnectTestCluster cluster = new ConnectTestCluster();
 * cluster.start();
 *
 * cluster.createConnector("my-sink", Map.of(
 *     "connector.class", "com.example.MySinkConnector",
 *     "topics", "my-topic"
 * ));
 *
 * ConnectorAssertions.assertConnectorRunning(cluster, "my-sink");
 * cluster.stop();
 * }</pre>
 */
public class ConnectTestCluster {

    private static final Logger log = LoggerFactory.getLogger(ConnectTestCluster.class);

    private static final int DEFAULT_REST_PORT = 28083; // Use non-default port to avoid conflicts
    private static final int STARTUP_TIMEOUT_SECONDS = 60;

    private final EmbeddedKafkaCluster kafka;
    private int restPort;
    private boolean running = false;
    private Process connectProcess;

    private final ObjectMapper objectMapper = new ObjectMapper();
    private HttpClient httpClient;

    public ConnectTestCluster() {
        this(DEFAULT_REST_PORT);
    }

    public ConnectTestCluster(int restPort) {
        this.kafka = new EmbeddedKafkaCluster();
        this.restPort = restPort;
    }

    /**
     * Start the cluster: starts embedded Kafka, then the Connect worker.
     */
    public void start() {
        log.info("Starting Connect test cluster (REST port {})", restPort);

        kafka.start();

        httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(5))
                .build();

        startConnectWorker();
        waitForConnectReady();

        running = true;
        log.info("Connect test cluster started");
    }

    /**
     * Stop the cluster: stops the Connect worker, then Kafka.
     */
    public void stop() {
        if (!running) {
            return;
        }
        log.info("Stopping Connect test cluster");

        if (connectProcess != null && connectProcess.isAlive()) {
            connectProcess.destroy();
            try {
                connectProcess.waitFor(10, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        kafka.stop();
        running = false;
        log.info("Connect test cluster stopped");
    }

    /**
     * Create a connector with the given name and configuration.
     */
    @SuppressWarnings("unchecked")
    public void createConnector(String name, Map<String, String> config) {
        ensureRunning();
        log.info("Creating connector '{}' with {} config entries", name, config.size());

        Map<String, Object> payload = Map.of("name", name, "config", config);
        try {
            String body = objectMapper.writeValueAsString(payload);
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(getRestUrl() + "/connectors"))
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(body))
                    .build();

            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() >= 400) {
                throw new RuntimeException("Failed to create connector '" + name
                        + "': HTTP " + response.statusCode() + " - " + response.body());
            }
            log.debug("Connector '{}' created", name);
        } catch (IOException | InterruptedException e) {
            throw new RuntimeException("Error creating connector '" + name + "'", e);
        }
    }

    /**
     * Get the full status of a connector.
     */
    @SuppressWarnings("unchecked")
    public Map<String, Object> getConnectorStatus(String name) {
        ensureRunning();
        try {
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(getRestUrl() + "/connectors/" + name + "/status"))
                    .GET()
                    .build();

            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() == 404) {
                throw new RuntimeException("Connector '" + name + "' not found");
            }
            Map<String, Object> status = (Map<String, Object>) objectMapper.readValue(response.body(), Map.class);
            Map<String, Object> connector = (Map<String, Object>) status.get("connector");
            return Map.of(
                "name", name,
                "state", connector != null ? connector.getOrDefault("state", "UNKNOWN") : "UNKNOWN",
                "trace", connector != null ? connector.getOrDefault("trace", "") : ""
            );
        } catch (IOException | InterruptedException e) {
            throw new RuntimeException("Error getting connector status for '" + name + "'", e);
        }
    }

    /**
     * Delete a connector by name.
     */
    public void deleteConnector(String name) {
        ensureRunning();
        log.info("Deleting connector '{}'", name);
        try {
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(getRestUrl() + "/connectors/" + name))
                    .DELETE()
                    .build();
            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() >= 400 && response.statusCode() != 404) {
                throw new RuntimeException("Failed to delete connector '" + name
                        + "': HTTP " + response.statusCode());
            }
        } catch (IOException | InterruptedException e) {
            throw new RuntimeException("Error deleting connector '" + name + "'", e);
        }
    }

    /**
     * List all connector names.
     */
    @SuppressWarnings("unchecked")
    public List<String> listConnectors() {
        ensureRunning();
        try {
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(getRestUrl() + "/connectors"))
                    .GET()
                    .build();
            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
            return (List<String>) objectMapper.readValue(response.body(), List.class);
        } catch (IOException | InterruptedException e) {
            throw new RuntimeException("Error listing connectors", e);
        }
    }

    /**
     * Delete all connectors (used to clean up between tests).
     */
    public void cleanup() {
        if (!running) return;
        log.debug("Cleaning up all connectors");
        try {
            listConnectors().forEach(this::deleteConnector);
        } catch (Exception e) {
            log.warn("Error during cleanup", e);
        }
    }

    private void startConnectWorker() {
        // Write a minimal standalone worker config
        try {
            String workerProps = "bootstrap.servers=" + kafka.getBootstrapServers() + "\n"
                    + "key.converter=org.apache.kafka.connect.json.JsonConverter\n"
                    + "value.converter=org.apache.kafka.connect.json.JsonConverter\n"
                    + "key.converter.schemas.enable=false\n"
                    + "value.converter.schemas.enable=false\n"
                    + "offset.storage.file.filename=/tmp/kot-test-offsets-" + restPort + ".data\n"
                    + "rest.port=" + restPort + "\n"
                    + "plugin.path=target,plugins\n";

            java.nio.file.Path workerCfg = java.nio.file.Files.createTempFile("kot-test-worker-", ".properties");
            java.nio.file.Files.writeString(workerCfg, workerProps);
            workerCfg.toFile().deleteOnExit();

            String script = findConnectStandaloneScript();
            ProcessBuilder pb = script != null
                    ? new ProcessBuilder(script, workerCfg.toString())
                    : new ProcessBuilder("java", "-cp", System.getProperty("java.class.path"),
                            "org.apache.kafka.connect.cli.ConnectStandalone", workerCfg.toString());

            pb.redirectOutput(ProcessBuilder.Redirect.DISCARD);
            pb.redirectError(ProcessBuilder.Redirect.DISCARD);
            connectProcess = pb.start();
        } catch (IOException e) {
            log.warn("Could not start Connect worker process: {}. Running in REST-less mode.", e.getMessage());
        }
    }

    private void waitForConnectReady() {
        long deadline = System.currentTimeMillis() + STARTUP_TIMEOUT_SECONDS * 1000L;
        while (System.currentTimeMillis() < deadline) {
            try {
                HttpRequest request = HttpRequest.newBuilder()
                        .uri(URI.create(getRestUrl() + "/"))
                        .timeout(Duration.ofSeconds(2))
                        .GET()
                        .build();
                HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
                if (response.statusCode() == 200) {
                    log.info("Connect worker ready at {}", getRestUrl());
                    return;
                }
            } catch (Exception e) {
                // Not ready yet
            }
            try {
                Thread.sleep(1000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
        log.warn("Connect worker did not become ready within {}s; tests may fail", STARTUP_TIMEOUT_SECONDS);
    }

    private String findConnectStandaloneScript() {
        String kafkaHome = System.getenv("KAFKA_HOME");
        if (kafkaHome != null) {
            java.nio.file.Path script = java.nio.file.Path.of(kafkaHome, "bin", "connect-standalone.sh");
            if (java.nio.file.Files.isExecutable(script)) {
                return script.toString();
            }
        }
        return null;
    }

    private void ensureRunning() {
        if (!running) {
            throw new IllegalStateException("Cluster is not running; call start() first");
        }
    }

    public String getBootstrapServers() {
        return kafka.getBootstrapServers();
    }

    public EmbeddedKafkaCluster getKafka() {
        return kafka;
    }

    public int getRestPort() {
        return restPort;
    }

    public String getRestUrl() {
        return "http://localhost:" + restPort;
    }

    public boolean isRunning() {
        return running;
    }
}
