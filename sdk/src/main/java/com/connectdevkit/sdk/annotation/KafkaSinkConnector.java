package com.connectdevkit.sdk.annotation;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Marks a class as a Kafka Sink Connector.
 *
 * <pre>{@code
 * @KafkaSinkConnector(
 *     name = "ElasticsearchSink",
 *     version = "1.0.0",
 *     description = "Sink connector for Elasticsearch"
 * )
 * public class MySinkConnector extends SinkConnectorBase { ... }
 * }</pre>
 */
@Target(ElementType.TYPE)
@Retention(RetentionPolicy.RUNTIME)
public @interface KafkaSinkConnector {

    /**
     * Unique connector name.
     */
    String name();

    /**
     * Semantic version string.
     */
    String version() default "0.1.0";

    /**
     * Human-readable description.
     */
    String description() default "";
}
