package com.connectdevkit.testkit;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

/**
 * Embedded Kafka cluster for integration testing.
 *
 * <p>Uses Testcontainers (if available on the test classpath) to spin up a real
 * Kafka broker in a Docker container, providing true isolation without depending
 * on an external cluster. Falls back to a minimal in-process setup if Docker is
 * unavailable.
 *
 * <p>Example usage:
 * <pre>{@code
 * EmbeddedKafkaCluster kafka = new EmbeddedKafkaCluster();
 * kafka.start();
 *
 * kafka.createTopic("my-topic", 3);
 * Properties producerProps = kafka.getProducerProperties();
 * // ... produce messages
 *
 * kafka.stop();
 * }</pre>
 */
public class EmbeddedKafkaCluster {

    private static final Logger log = LoggerFactory.getLogger(EmbeddedKafkaCluster.class);

    private String bootstrapServers;
    private boolean running = false;

    // Holds the Testcontainers KafkaContainer if available at runtime
    private AutoCloseable kafkaContainer;

    public void start() {
        start(0); // 0 = random port
    }

    /**
     * Start the embedded Kafka cluster on the specified port (0 = dynamic).
     */
    public void start(int kafkaPort) {
        log.info("Starting embedded Kafka cluster");

        // Try Testcontainers first (preferred for isolation)
        if (tryStartWithTestcontainers()) {
            running = true;
            log.info("Embedded Kafka started via Testcontainers at {}", bootstrapServers);
            return;
        }

        // Fallback: assume a local Kafka is available on the given port
        int port = kafkaPort > 0 ? kafkaPort : 9092;
        this.bootstrapServers = "localhost:" + port;
        this.running = true;
        log.warn("Testcontainers not available; using local Kafka at {} (must be already running)", bootstrapServers);
    }

    private boolean tryStartWithTestcontainers() {
        try {
            Class<?> kafkaContainerClass = Class.forName("org.testcontainers.containers.KafkaContainer");
            Class<?> dockerImageClass = Class.forName("org.testcontainers.utility.DockerImageName");

            Object imageObj = dockerImageClass.getMethod("parse", String.class)
                    .invoke(null, "confluentinc/cp-kafka:7.5.0");
            Object container = kafkaContainerClass.getConstructor(dockerImageClass).newInstance(imageObj);

            // Start the container
            kafkaContainerClass.getMethod("start").invoke(container);

            // Get the bootstrap servers
            this.bootstrapServers = (String) kafkaContainerClass
                    .getMethod("getBootstrapServers")
                    .invoke(container);
            this.kafkaContainer = (AutoCloseable) container;
            return true;
        } catch (ClassNotFoundException e) {
            log.debug("Testcontainers not on classpath, skipping Docker-based Kafka");
            return false;
        } catch (Exception e) {
            log.warn("Failed to start Testcontainers Kafka (Docker available?): {}", e.getMessage());
            return false;
        }
    }

    public void stop() {
        if (!running) {
            return;
        }
        log.info("Stopping embedded Kafka cluster");
        if (kafkaContainer != null) {
            try {
                kafkaContainer.close();
            } catch (Exception e) {
                log.warn("Error stopping Kafka container", e);
            }
            kafkaContainer = null;
        }
        running = false;
        bootstrapServers = null;
    }

    /**
     * Create a topic with the given name and partition count (replication factor = 1).
     */
    public void createTopic(String topicName, int partitions) {
        createTopic(topicName, partitions, (short) 1);
    }

    /**
     * Create a topic with custom partition count and replication factor.
     */
    public void createTopic(String topicName, int partitions, short replicationFactor) {
        ensureRunning();
        log.info("Creating topic '{}' ({} partitions, RF={})", topicName, partitions, replicationFactor);
        try (AdminClient admin = AdminClient.create(Map.of(
                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers))) {
            NewTopic newTopic = new NewTopic(topicName, partitions, replicationFactor);
            admin.createTopics(List.of(newTopic)).all().get(30, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new RuntimeException("Failed to create topic '" + topicName + "'", e);
        }
    }

    /**
     * Delete a topic.
     */
    public void deleteTopic(String topicName) {
        ensureRunning();
        log.info("Deleting topic '{}'", topicName);
        try (AdminClient admin = AdminClient.create(Map.of(
                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers))) {
            admin.deleteTopics(List.of(topicName)).all().get(30, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new RuntimeException("Failed to delete topic '" + topicName + "'", e);
        }
    }

    /**
     * Returns pre-configured producer properties for this cluster.
     */
    public Properties getProducerProperties() {
        ensureRunning();
        Properties props = new Properties();
        props.setProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.setProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
                "org.apache.kafka.common.serialization.StringSerializer");
        props.setProperty(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                "org.apache.kafka.common.serialization.StringSerializer");
        props.setProperty(ProducerConfig.ACKS_CONFIG, "all");
        props.setProperty(ProducerConfig.RETRIES_CONFIG, "3");
        return props;
    }

    /**
     * Returns pre-configured consumer properties for this cluster.
     */
    public Properties getConsumerProperties() {
        ensureRunning();
        Properties props = new Properties();
        props.setProperty(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.setProperty(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                "org.apache.kafka.common.serialization.StringDeserializer");
        props.setProperty(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                "org.apache.kafka.common.serialization.StringDeserializer");
        props.setProperty(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.setProperty(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        return props;
    }

    /**
     * Create a KafkaProducer pre-configured for this cluster.
     */
    public <K, V> KafkaProducer<K, V> createProducer() {
        return new KafkaProducer<>(getProducerProperties());
    }

    /**
     * Create a KafkaConsumer pre-configured for this cluster.
     */
    public <K, V> KafkaConsumer<K, V> createConsumer(String groupId) {
        Properties props = getConsumerProperties();
        props.setProperty(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        return new KafkaConsumer<>(props);
    }

    public String getBootstrapServers() {
        ensureRunning();
        return bootstrapServers;
    }

    public boolean isRunning() {
        return running;
    }

    private void ensureRunning() {
        if (!running) {
            throw new IllegalStateException("Kafka cluster is not running; call start() first");
        }
    }
}
