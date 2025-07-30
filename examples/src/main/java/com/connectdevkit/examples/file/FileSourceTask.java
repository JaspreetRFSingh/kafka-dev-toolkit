package com.connectdevkit.examples.file;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTask;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedReader;
import java.io.FileReader;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

/**
 * Source task that tails a file and emits each new line as a Kafka record.
 *
 * <p>The task tracks its position using Connect's offset storage so it
 * resumes from where it left off after a restart.
 */
public class FileSourceTask extends SourceTask {

    private static final Logger log = LoggerFactory.getLogger(FileSourceTask.class);
    private static final String OFFSET_KEY = "file.position";
    private static final String PARTITION_KEY = "file.path";

    private String filePath;
    private String topic;
    private int pollIntervalMs;
    private int batchSize;
    private long filePosition = 0;

    @Override
    public String version() {
        return "1.0.0";
    }

    @Override
    public void start(Map<String, String> config) {
        filePath   = config.get(FileSourceConnector.FILE_PATH_CONFIG);
        topic      = config.get(FileSourceConnector.TOPIC_CONFIG);
        pollIntervalMs = Integer.parseInt(
                config.getOrDefault(FileSourceConnector.POLL_INTERVAL_CONFIG, "1000"));
        batchSize  = Integer.parseInt(
                config.getOrDefault(FileSourceConnector.BATCH_SIZE_CONFIG, "500"));

        // Restore saved offset, if any
        Map<String, Object> savedOffset = context.offsetStorageReader()
                .offset(sourcePartition());
        if (savedOffset != null && savedOffset.get(OFFSET_KEY) instanceof Number n) {
            filePosition = n.longValue();
            log.info("Resuming file '{}' from byte offset {}", filePath, filePosition);
        } else {
            log.info("Starting file '{}' from the beginning", filePath);
        }
    }

    @Override
    public List<SourceRecord> poll() throws InterruptedException {
        Path path = Path.of(filePath);
        if (!Files.exists(path)) {
            log.warn("File '{}' does not exist yet, waiting...", filePath);
            Thread.sleep(pollIntervalMs);
            return Collections.emptyList();
        }

        // Check if the file has been rotated (inode changed or file is shorter than offset)
        try {
            BasicFileAttributes attrs = Files.readAttributes(path, BasicFileAttributes.class);
            if (attrs.size() < filePosition) {
                log.info("File '{}' appears to have been rotated, resetting to beginning", filePath);
                filePosition = 0;
            }
        } catch (IOException e) {
            log.error("Error reading file attributes for '{}'", filePath, e);
        }

        List<SourceRecord> records = new ArrayList<>();
        try (BufferedReader reader = new BufferedReader(new FileReader(filePath))) {
            reader.skip(filePosition);

            String line;
            int count = 0;
            while (count < batchSize && (line = reader.readLine()) != null) {
                filePosition += line.getBytes().length + 1; // +1 for newline

                SourceRecord record = new SourceRecord(
                        sourcePartition(),
                        sourceOffset(),
                        topic,
                        Schema.STRING_SCHEMA,
                        null, // no key
                        Schema.STRING_SCHEMA,
                        line
                );
                records.add(record);
                count++;
            }
        } catch (IOException e) {
            log.error("Error reading file '{}'", filePath, e);
        }

        if (records.isEmpty()) {
            Thread.sleep(pollIntervalMs);
        }

        return records;
    }

    @Override
    public void stop() {
        log.info("Stopping FileSourceTask for file '{}'", filePath);
    }

    private Map<String, String> sourcePartition() {
        return Map.of(PARTITION_KEY, filePath);
    }

    private Map<String, Long> sourceOffset() {
        return Map.of(OFFSET_KEY, filePosition);
    }
}
