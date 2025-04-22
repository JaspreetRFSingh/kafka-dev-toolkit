package com.connectdevkit.sdk.annotation;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Marks a class as a Kafka Connect Single Message Transform (SMT).
 *
 * SMTs are applied to each record flowing through a connector. Use this
 * annotation to register custom transforms.
 *
 * <pre>{@code
 * @SmtTransform(
 *     name = "PiiMasking",
 *     description = "Masks PII fields in records"
 * )
 * public class PiiMaskingSmt implements Transformation<...> { ... }
 * }</pre>
 */
@Target(ElementType.TYPE)
@Retention(RetentionPolicy.RUNTIME)
public @interface SmtTransform {

    /**
     * Transform name (used in connector config).
     */
    String name();

    /**
     * Human-readable description.
     */
    String description() default "";
}
