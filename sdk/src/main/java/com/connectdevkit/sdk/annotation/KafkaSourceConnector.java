package com.connectdevkit.sdk.annotation;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Marks a class as a Kafka Source Connector.
 *
 * This annotation triggers automatic config generation and registers the connector
 * with the DevKit runtime. The annotated class must extend {@link com.connectdevkit.sdk.core.SourceConnectorBase}.
 *
 * <pre>{@code
 * @KafkaSourceConnector(
 *     name = "MyCdcConnector",
 *     version = "1.0.0",
 *     description = "CDC source connector for PostgreSQL"
 * )
 * public class MyCdcConnector extends SourceConnectorBase { ... }
 * }</pre>
 */
@Target(ElementType.TYPE)
@Retention(RetentionPolicy.RUNTIME)
public @interface KafkaSourceConnector {

    /**
     * Unique connector name (used in config generation and REST API).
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
