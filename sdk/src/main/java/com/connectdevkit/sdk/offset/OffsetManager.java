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
 * <p>Wraps both the {@link OffsetStorageReader} (available at task initialisation)
 * and the {@link SourceTaskContext} (which gives access to the writer indirectly
 * via committed {@code SourceRecord} offsets). The reader is used to restore the
 * last committed offset on startup; new offsets are embedded in each
 * {@code SourceRecord} produced by the task and committed by the framework.
 *
 * <p>Typical usage in a source task:
 * <pre>{@code
 * // In SourceTask.start():
 * OffsetManager offsets = new OffsetManager(
 *     context.offsetStorageReader(),
 *     Map.of("table", "orders")
 * );
 * Long lastId = offsets.getLongOffset("last_id");
 * long resumeFrom = lastId != null ? lastId + 1 : 0L;
 *
 * // In SourceTask.poll(), attach offset to each record:
 * new SourceRecord(
 *     offsets.getPartition(),
 *     Map.of("last_id", currentId),   // this becomes the new offset
 *     topic, schema, value
 * );
 * }</pre>
 */
public class OffsetManager {

    private static final Logger log = LoggerFactory.getLogger(OffsetManager.class);

    private final OffsetStorageReader offsetReader;
    private final Map<String, String> partition;

    /**
     * Create an OffsetManager for the given partition key.
     *
     * @param offsetReader reader obtained from {@code SourceTaskContext.offsetStorageReader()}
     * @param partition    map uniquely identifying this source partition (e.g. {"table": "orders"})
     */
    public OffsetManager(OffsetStorageReader offsetReader, Map<String, String> partition) {
        this.offsetReader = offsetReader;
        this.partition = Collections.unmodifiableMap(partition);
    }

    /**
     * Create an OffsetManager directly from the full task context.
     */
    public static OffsetManager fromContext(SourceTaskContext context, Map<String, String> partition) {
        return new OffsetManager(context.offsetStorageReader(), partition);
    }

    // ---- Read offsets ----

    /**
     * Get the current committed offset map for this partition.
     * Returns {@code null} if no offset has been committed yet (first run).
     */
    public Map<String, Object> getOffset() {
        return offsetReader.offset(partition);
    }

    /**
     * Get the current offset for an arbitrary partition key.
     */
    public Map<String, Object> getOffset(Map<String, ?> partition) {
        return offsetReader.offset(partition);
    }

    /**
     * Get a specific offset value by key, or {@code null} if not present.
     */
    public Object getOffsetValue(String key) {
        Map<String, Object> offset = getOffset();
        return offset != null ? offset.get(key) : null;
    }

    /**
     * Get an offset value as {@code Long}, attempting coercion from Number or String.
     * Returns {@code null} if the key is absent or the value cannot be parsed.
     */
    public Long getLongOffset(String key) {
        Object val = getOffsetValue(key);
        if (val == null) return null;
        if (val instanceof Long l) return l;
        if (val instanceof Number n) return n.longValue();
        try {
            return Long.parseLong(val.toString());
        } catch (NumberFormatException e) {
            log.warn("Cannot parse offset '{}' = '{}' as Long", key, val);
            return null;
        }
    }

    /**
     * Get an offset value as {@code String}.
     */
    public String getStringOffset(String key) {
        Object val = getOffsetValue(key);
        return val != null ? val.toString() : null;
    }

    /**
     * Get an offset value as {@code Boolean}.
     */
    public Boolean getBooleanOffset(String key) {
        Object val = getOffsetValue(key);
        if (val == null) return null;
        if (val instanceof Boolean b) return b;
        return Boolean.parseBoolean(val.toString());
    }

    /**
     * Check whether any offset has been committed for this partition.
     */
    public boolean hasOffset() {
        return getOffset() != null;
    }

    /**
     * Returns the partition map identifying the source partition.
     */
    public Map<String, String> getPartition() {
        return partition;
    }
}
