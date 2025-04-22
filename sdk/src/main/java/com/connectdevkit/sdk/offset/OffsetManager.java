package com.connectdevkit.sdk.offset;

import org.apache.kafka.connect.source.SourceTaskContext;
import org.apache.kafka.connect.storage.OffsetStorageReader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.Map;

/**
 * Manages source offsets for connectors that need to track their position.
 *
 * <p>Typical usage in a source connector:</p>
 * <pre>{@code
 * OffsetManager offsets = new OffsetManager(context.offsetStorageReader());
 * Map<String, Object> partition = Map.of("database", "users", "table", "orders");
 * Map<String, Object> offset = offsets.getOffset(partition);
 *
 * if (offset == null) {
 *     // First run - start from beginning
 * } else {
 *     long lastId = (Long) offset.get("id");
 *     // Resume from lastId
 * }
 * }</pre>
 */
public class OffsetManager {

    private static final Logger log = LoggerFactory.getLogger(OffsetManager.class);

    private static final String DEFAULT_OFFSET_KEY = "position";

    private final OffsetStorageReader offsetReader;
    // TODO: We need a writer too but that's only available in the task context.
    //  Probably need to pass the SourceTaskContext through.

    /**
     * Partition key used to store this connector's offsets.
     */
    private final Map<String, String> partition;

    public OffsetManager(OffsetStorageReader offsetReader, Map<String, String> partition) {
        this.offsetReader = offsetReader;
        this.partition = partition;
    }

    /**
     * Get the current offset for the stored partition.
     * Returns null if no offset has been committed yet.
     */
    public Map<String, Object> getOffset() {
        return offsetReader.offset(partition);
    }

    /**
     * Get the offset for a specific partition.
     */
    public Map<String, Object> getOffset(Map<String, ?> partition) {
        return offsetReader.offset(partition);
    }

    /**
     * Get a specific offset value by key.
     */
    public Object getOffsetValue(String key) {
        Map<String, Object> offset = getOffset();
        return offset != null ? offset.get(key) : null;
    }

    /**
     * Convenience method to get a Long offset value.
     */
    public Long getLongOffset(String key) {
        Object val = getOffsetValue(key);
        if (val == null) return null;
        if (val instanceof Long) return (Long) val;
        if (val instanceof Number) return ((Number) val).longValue();
        try {
            return Long.parseLong(val.toString());
        } catch (NumberFormatException e) {
            log.warn("Could not parse offset value for {} as Long: {}", key, val);
            return null;
        }
    }

    /**
     * Convenience method to get a String offset value.
     */
    public String getStringOffset(String key) {
        Object val = getOffsetValue(key);
        return val != null ? val.toString() : null;
    }

    public Map<String, String> getPartition() {
        return Collections.unmodifiableMap(partition);
    }
}
