package com.connectdevkit.testkit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;

/**
 * Manages a full Kafka Connect test cluster (embedded Kafka + Connect worker).
 *
 * <p>This is the main entry point for integration testing. It starts an
 * embedded Kafka broker and a Connect worker, then provides methods to
 * create/manage connectors.</p>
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
 * cluster.stop();
 * }</pre>
 */
public class ConnectTestCluster {

    private static final Logger log = LoggerFactory.getLogger(ConnectTestCluster.class);

    private static final int DEFAULT_REST_PORT = 8083;

    private EmbeddedKafkaCluster kafka;
    private boolean running = false;
    private int restPort = DEFAULT_REST_PORT;

    public ConnectTestCluster() {
        this.kafka = new EmbeddedKafkaCluster();
    }

    public ConnectTestCluster(int restPort) {
        this();
        this.restPort = restPort;
    }

    /**
     * Start the cluster (Kafka + Connect worker).
     */
    public void start() {
        log.info("Starting Connect test cluster on port {}", restPort);

        kafka.start();
        // TODO: Start the Connect worker with the Kafka bootstrap servers
        // This would configure a standalone Connect runtime

        running = true;
        log.info("Connect test cluster started");
    }

    /**
     * Stop the cluster and release resources.
     */
    public void stop() {
        if (running) {
            log.info("Stopping Connect test cluster");
            // TODO: Stop Connect worker
            kafka.stop();
            running = false;
        }
    }

    /**
     * Create a connector with the given configuration.
     *
     * @param name   Connector name
     * @param config Connector configuration map
     */
    public void createConnector(String name, Map<String, String> config) {
        if (!running) {
            throw new IllegalStateException("Cluster is not running");
        }
        log.info("Creating connector '{}' with {} config entries", name, config.size());
        // TODO: Submit connector via Connect REST API
        // This would POST to /connectors endpoint
    }

    /**
     * Get the status of a connector.
     */
    public Map<String, Object> getConnectorStatus(String name) {
        if (!running) {
            throw new IllegalStateException("Cluster is not running");
        }
        // TODO: GET /connectors/{name}/status
        return Map.of("name", name, "state", "RUNNING");
    }

    /**
     * Delete a connector.
     */
    public void deleteConnector(String name) {
        if (!running) {
            throw new IllegalStateException("Cluster is not running");
        }
        log.info("Deleting connector '{}'", name);
        // TODO: DELETE /connectors/{name}
    }

    /**
     * Clean up all connectors (called between tests).
     */
    public void cleanup() {
        // TODO: List all connectors and delete them
        log.debug("Cleaning up test connectors");
    }

    public String getBootstrapServers() {
        return kafka.getBootstrapServers();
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

    public EmbeddedKafkaCluster getKafka() {
        return kafka;
    }
}
