package com.connectdevkit.sdk.core;

import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.sink.SinkRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collection;
import java.util.List;
import java.util.Map;

/**
 * Base class for Connector Tasks.
 *
 * Every connector has at least one task. Tasks do the actual work of
 * reading from or writing to the external system.
 *
 * <p>For source tasks, implement {@link #poll()} to return records.
 * For sink tasks, implement {@link #put(Collection)} to consume records.</p>
 */
public abstract class TaskBase {

    protected final Logger log = LoggerFactory.getLogger(getClass());

    private Map<String, String> config;

    /**
     * Initialise the task with the provided configuration.
     */
    public void init(Map<String, String> config) {
        this.config = config;
        log.info("Task initialised with {} config entries", config.size());
    }

    /**
     * Called during task shutdown. Close any open resources here.
     */
    public void shutdown() {
        log.info("Task shutting down");
    }

    /**
     * For SOURCE tasks: poll for new records. Return an empty list if
     * nothing is available (do NOT return null).
     */
    public List<SourceRecord> poll() {
        // Default: no-op, return empty list. Source tasks must override.
        return List.of();
    }

    /**
     * For SINK tasks: process a batch of records.
     */
    public void put(Collection<SinkRecord> records) {
        // Default: no-op, sink tasks must override.
        log.debug("Received {} records (no-op - override put() to handle)", records.size());
    }

    /**
     * Flush callback. Called before offsets are committed.
     * Default implementation is a no-op.
     */
    public void flush(Map<Map<String, ?>, Map<String, ?>> offsets) {
        // TODO: Consider adding retry logic here for transient failures
    }

    public Map<String, String> getConfig() {
        return config;
    }

    /**
     * Helper: get a config value with a default.
     */
    protected String configValue(String key, String defaultValue) {
        return config != null ? config.getOrDefault(key, defaultValue) : defaultValue;
    }

    /**
     * Helper: parse an int config value with a default.
     */
    protected int configInt(String key, int defaultValue) {
        String val = configValue(key, String.valueOf(defaultValue));
        try {
            return Integer.parseInt(val);
        } catch (NumberFormatException e) {
            log.warn("Invalid integer for key {}: {}, using default {}", key, val, defaultValue);
            return defaultValue;
        }
    }
}
