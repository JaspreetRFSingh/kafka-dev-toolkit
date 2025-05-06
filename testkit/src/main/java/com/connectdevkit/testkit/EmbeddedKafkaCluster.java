package com.connectdevkit.testkit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;

/**
 * Embedded Kafka cluster for testing.
 *
 * <p>Wraps a local Kafka broker that can be started/stopped for integration
 * tests. Uses the testcontainers library for Docker-based isolation in
 * real CI environments.</p>
 *
 * TODO: Consider using Confluent's embedded Kafka for faster local tests.
 * TODO: Add support for schema registry.
 */
public class EmbeddedKafkaCluster {

    private static final Logger log = LoggerFactory.getLogger(EmbeddedKafkaCluster.class);

    private static final int DEFAULT_KAFKA_PORT = 9092;
    private static final int DEFAULT_ZOOKEEPER_PORT = 2181;

    private String bootstrapServers;
    private boolean running = false;

    // TODO: This should eventually use testcontainers for real isolation
    // For now it's a placeholder for the embedded setup

    public void start() {
        start(DEFAULT_KAFKA_PORT);
    }

    public void start(int kafkaPort) {
        log.info("Starting embedded Kafka on port {}", kafkaPort);

        // TODO: Actually start Kafka broker (using kafka.embedded or testcontainers)
        // This is a skeleton implementation - real code would start
        // Zookeeper + Kafka broker processes

        this.bootstrapServers = "localhost:" + kafkaPort;
        this.running = true;

        log.info("Embedded Kafka started at {}", bootstrapServers);
    }

    public void stop() {
        if (running) {
            log.info("Stopping embedded Kafka");
            // TODO: Stop Kafka + Zookeeper
            this.running = false;
            this.bootstrapServers = null;
        }
    }

    public String getBootstrapServers() {
        if (!running) {
            throw new IllegalStateException("Kafka cluster is not running");
        }
        return bootstrapServers;
    }

    public boolean isRunning() {
        return running;
    }

    /**
     * Create a topic with the given number of partitions.
     */
    public void createTopic(String topicName, int partitions) {
        if (!running) {
            throw new IllegalStateException("Kafka cluster is not running");
        }
        log.info("Creating topic '{}' with {} partitions", topicName, partitions);
        // TODO: Implement topic creation via AdminClient
    }

    /**
     * Create a topic with custom replication factor.
     */
    public void createTopic(String topicName, int partitions, short replicationFactor) {
        if (!running) {
            throw new IllegalStateException("Kafka cluster is not running");
        }
        log.info("Creating topic '{}' with {} partitions and RF={}",
            topicName, partitions, replicationFactor);
        // TODO: Implement with AdminClient
    }

    /**
     * Delete a topic.
     */
    public void deleteTopic(String topicName) {
        if (!running) {
            throw new IllegalStateException("Kafka cluster is not running");
        }
        log.info("Deleting topic '{}'", topicName);
        // TODO: Implement with AdminClient
    }

    /**
     * Get Kafka consumer properties pre-configured for this cluster.
     */
    public Properties getConsumerProperties() {
        Properties props = new Properties();
        props.setProperty("bootstrap.servers", getBootstrapServers());
        // TODO: Add more sensible defaults
        return props;
    }

    /**
     * Get Kafka producer properties pre-configured for this cluster.
     */
    public Properties getProducerProperties() {
        Properties props = new Properties();
        props.setProperty("bootstrap.servers", getBootstrapServers());
        // TODO: Add more sensible defaults
        return props;
    }
}
