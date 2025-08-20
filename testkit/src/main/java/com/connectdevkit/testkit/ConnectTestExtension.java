package com.connectdevkit.testkit;

import org.junit.jupiter.api.extension.AfterAllCallback;
import org.junit.jupiter.api.extension.AfterEachCallback;
import org.junit.jupiter.api.extension.BeforeAllCallback;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.ParameterContext;
import org.junit.jupiter.api.extension.ParameterResolver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;
import java.util.Arrays;

/**
 * JUnit 5 extension that manages the lifecycle of a {@link ConnectTestCluster}
 * for integration tests.
 *
 * <p>The cluster is started once before all tests in the class and stopped after
 * all tests complete. All connectors are deleted between tests via
 * {@link ConnectTestCluster#cleanup()}.
 *
 * <p>Usage:
 * <pre>{@code
 * @ExtendWith(ConnectTestExtension.class)
 * class MyConnectorTest {
 *
 *     @ConnectCluster
 *     ConnectTestCluster cluster;   // field injected by the extension
 *
 *     @Test
 *     void shouldProduceRecords() {
 *         cluster.createConnector("file-source", Map.of(
 *             "connector.class", "com.example.FileSourceConnector",
 *             "file.path", "/tmp/test.log",
 *             "topic", "output"
 *         ));
 *         ConnectorAssertions.assertConnectorRunning(cluster, "file-source");
 *     }
 * }
 * }</pre>
 */
public class ConnectTestExtension
        implements BeforeAllCallback, AfterAllCallback, AfterEachCallback, ParameterResolver {

    private static final Logger log = LoggerFactory.getLogger(ConnectTestExtension.class);

    private static final ExtensionContext.Namespace NAMESPACE =
            ExtensionContext.Namespace.create(ConnectTestExtension.class);

    /**
     * Marks a {@code ConnectTestCluster} field for injection by this extension.
     */
    @Target(ElementType.FIELD)
    @Retention(RetentionPolicy.RUNTIME)
    public @interface ConnectCluster {
        /** Override the Connect REST port (default: 28083). */
        int restPort() default 0;
    }

    @Override
    public void beforeAll(ExtensionContext context) {
        ConnectTestCluster cluster = createCluster(context.getRequiredTestClass());
        cluster.start();
        context.getStore(NAMESPACE).put("cluster", cluster);
        log.info("ConnectTestCluster started for {}", context.getRequiredTestClass().getSimpleName());
    }

    @Override
    public void afterAll(ExtensionContext context) {
        ConnectTestCluster cluster = context.getStore(NAMESPACE).get("cluster", ConnectTestCluster.class);
        if (cluster != null) {
            cluster.stop();
            log.info("ConnectTestCluster stopped");
        }
    }

    @Override
    public void afterEach(ExtensionContext context) {
        ConnectTestCluster cluster = getCluster(context);
        if (cluster != null) {
            cluster.cleanup();
        }
    }

    @Override
    public boolean supportsParameter(ParameterContext paramCtx, ExtensionContext extCtx) {
        return ConnectTestCluster.class.equals(paramCtx.getParameter().getType());
    }

    @Override
    public Object resolveParameter(ParameterContext paramCtx, ExtensionContext extCtx) {
        ConnectTestCluster cluster = getCluster(extCtx);
        extCtx.getTestInstance().ifPresent(i -> injectFields(i, cluster));
        return cluster;
    }

    // --- Helpers ---

    private ConnectTestCluster createCluster(Class<?> testClass) {
        return Arrays.stream(testClass.getDeclaredFields())
                .filter(f -> f.isAnnotationPresent(ConnectCluster.class))
                .findFirst()
                .map(f -> {
                    int port = f.getAnnotation(ConnectCluster.class).restPort();
                    return new ConnectTestCluster(port > 0 ? port : 28083);
                })
                .orElseGet(ConnectTestCluster::new);
    }

    private ConnectTestCluster getCluster(ExtensionContext context) {
        ExtensionContext ctx = context;
        while (ctx != null) {
            ConnectTestCluster c = ctx.getStore(NAMESPACE).get("cluster", ConnectTestCluster.class);
            if (c != null) {
                ctx.getTestInstance().ifPresent(i -> injectFields(i, c));
                return c;
            }
            ctx = ctx.getParent().orElse(null);
        }
        return null;
    }

    private void injectFields(Object testInstance, ConnectTestCluster cluster) {
        Arrays.stream(testInstance.getClass().getDeclaredFields())
                .filter(f -> f.isAnnotationPresent(ConnectCluster.class)
                        && ConnectTestCluster.class.equals(f.getType()))
                .forEach(f -> {
                    f.setAccessible(true);
                    try {
                        if (f.get(testInstance) == null) {
                            f.set(testInstance, cluster);
                        }
                    } catch (IllegalAccessException e) {
                        log.warn("Could not inject cluster into field '{}'", f.getName(), e);
                    }
                });
    }
}
