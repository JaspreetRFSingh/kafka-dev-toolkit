package com.connectdevkit.examples.file;

import com.connectdevkit.sdk.annotation.KafkaSourceConnector;
import com.connectdevkit.sdk.config.ConfigDefinition;
import com.connectdevkit.sdk.core.SourceConnectorBase;
import org.apache.kafka.connect.connector.Task;

import java.util.List;

/**
 * Example Kafka Connect source connector that reads lines from a file
 * and produces them as records to a Kafka topic.
 *
 * <p>Configuration example:
 * <pre>
 * connector.class=com.connectdevkit.examples.file.FileSourceConnector
 * file.path=/var/log/app.log
 * topic=log-events
 * poll.interval.ms=1000
 * </pre>
 */
@KafkaSourceConnector(name = "file-source", version = "1.0.0")
public class FileSourceConnector extends SourceConnectorBase {

    static final String FILE_PATH_CONFIG = "file.path";
    static final String TOPIC_CONFIG = "topic";
    static final String POLL_INTERVAL_CONFIG = "poll.interval.ms";
    static final String BATCH_SIZE_CONFIG = "batch.size";

    @Override
    protected Class<? extends Task> taskClass() {
        return FileSourceTask.class;
    }

    @Override
    protected List<ConfigDefinition> configDefinitions() {
        return List.of(
            ConfigDefinition.required(FILE_PATH_CONFIG, ConfigDefinition.Type.STRING,
                "Absolute path to the file to read"),
            ConfigDefinition.required(TOPIC_CONFIG, ConfigDefinition.Type.STRING,
                "Kafka topic to produce records to"),
            ConfigDefinition.optional(POLL_INTERVAL_CONFIG, ConfigDefinition.Type.INT,
                1000, "Polling interval in milliseconds between file reads"),
            ConfigDefinition.optional(BATCH_SIZE_CONFIG, ConfigDefinition.Type.INT,
                500, "Maximum number of lines to read per poll call")
        );
    }
}
