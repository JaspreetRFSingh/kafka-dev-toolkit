package com.connectdevkit.cli.commands;

import picocli.CommandLine.Command;
import picocli.CommandLine.Option;
import picocli.CommandLine.Parameters;

import java.io.FileReader;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.Callable;

/**
 * Runs a Kafka Connect connector locally in standalone mode.
 *
 * <p>This command launches a standalone Kafka Connect worker process using
 * the official {@code connect-standalone.sh} script (or the equivalent Java
 * main class) that ships with the Kafka distribution on the classpath.
 *
 * <pre>
 *   kot run MyConnector.jar --config connector.properties
 *   kot run com.example.MyConnector --config connector.properties --dry-run
 * </pre>
 */
@Command(
    name = "run",
    description = "Run a Kafka Connect connector locally in standalone mode"
)
public class RunCommand implements Callable<Integer> {

    @Parameters(index = "0", description = "Path to connector JAR, or fully-qualified class name")
    private String connectorPath;

    @Option(names = {"-c", "--config"}, description = "Connector configuration file (.properties or .json)",
            required = true)
    private String configFile;

    @Option(names = {"-w", "--worker-config"}, description = "Connect worker configuration file",
            defaultValue = "")
    private String workerConfig;

    @Option(names = {"-o", "--offsets"}, description = "Offset storage file (default: /tmp/connect.offsets)")
    private String offsetFile;

    @Option(names = {"-p", "--port"}, description = "REST API port for the standalone worker",
            defaultValue = "8083")
    private int restPort;

    @Option(names = {"-d", "--debug"}, description = "Enable DEBUG logging")
    private boolean debug;

    @Option(names = {"--dry-run"}, description = "Validate configuration without starting the worker")
    private boolean dryRun;

    @Option(names = {"--bootstrap-servers"}, description = "Override Kafka bootstrap servers",
            defaultValue = "")
    private String bootstrapServers;

    @Override
    public Integer call() throws Exception {
        Path config = Path.of(configFile);
        if (!Files.exists(config)) {
            System.err.println("Error: config file not found: " + configFile);
            return 1;
        }

        // Load and validate connector properties
        Properties connectorProps = loadProperties(config);
        String connClass = connectorProps.getProperty("connector.class");
        if (connClass == null || connClass.isBlank()) {
            System.err.println("Error: 'connector.class' not set in config file");
            return 1;
        }

        System.out.printf("Connector class:  %s%n", connClass);
        System.out.printf("Config file:      %s%n", configFile);
        System.out.printf("REST port:        %d%n", restPort);

        if (!bootstrapServers.isBlank()) {
            connectorProps.setProperty("bootstrap.servers", bootstrapServers);
            System.out.printf("Bootstrap:        %s%n", bootstrapServers);
        }

        if (dryRun) {
            System.out.println();
            System.out.println("Dry-run: configuration validated successfully.");
            System.out.println("Properties loaded:");
            connectorProps.forEach((k, v) -> System.out.printf("  %-40s = %s%n", k, v));
            return 0;
        }

        // Build the standalone worker config if not provided
        Path workerCfgPath = resolveWorkerConfig(connectorProps);
        Path connectorCfgPath = config.toAbsolutePath();

        System.out.println();
        System.out.println("Starting standalone Connect worker...");

        List<String> cmd = buildCommand(workerCfgPath, connectorCfgPath);
        System.out.printf("Command: %s%n%n", String.join(" ", cmd));

        ProcessBuilder pb = new ProcessBuilder(cmd);
        pb.redirectOutput(ProcessBuilder.Redirect.INHERIT);
        pb.redirectError(ProcessBuilder.Redirect.INHERIT);

        // Pass debug env if requested
        if (debug) {
            pb.environment().put("KAFKA_LOG4J_OPTS",
                    "-Dlog4j.configuration=file:log4j.properties -Droot.logger=DEBUG,console");
        }

        Process process = pb.start();

        // Register shutdown hook to terminate gracefully
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("\nShutting down connector...");
            process.destroy();
        }));

        int exitCode = process.waitFor();
        System.out.printf("Worker exited with code %d%n", exitCode);
        return exitCode;
    }

    private Properties loadProperties(Path path) throws IOException {
        Properties props = new Properties();
        try (FileReader reader = new FileReader(path.toFile())) {
            props.load(reader);
        }
        return props;
    }

    private Path resolveWorkerConfig(Properties connectorProps) throws IOException {
        if (!workerConfig.isBlank()) {
            return Path.of(workerConfig).toAbsolutePath();
        }

        // Generate a minimal worker config from connector properties
        String bootstrap = connectorProps.getProperty("bootstrap.servers",
                bootstrapServers.isBlank() ? "localhost:9092" : bootstrapServers);
        String offsets = offsetFile != null ? offsetFile : "/tmp/connect-" + System.currentTimeMillis() + ".offsets";

        String workerProps = String.format("""
bootstrap.servers=%s
key.converter=org.apache.kafka.connect.json.JsonConverter
value.converter=org.apache.kafka.connect.json.JsonConverter
key.converter.schemas.enable=false
value.converter.schemas.enable=false
offset.storage.file.filename=%s
rest.port=%d
plugin.path=%s
""", bootstrap, offsets, restPort,
                System.getProperty("user.dir") + "/target:" + System.getProperty("user.dir") + "/plugins");

        Path tempFile = Files.createTempFile("kot-worker-", ".properties");
        Files.writeString(tempFile, workerProps);
        tempFile.toFile().deleteOnExit();
        return tempFile;
    }

    private List<String> buildCommand(Path workerCfgPath, Path connectorCfgPath) {
        // Try to find connect-standalone.sh on PATH or use Java main class
        String connectStandalone = findConnectStandalone();

        List<String> cmd = new ArrayList<>();
        if (connectStandalone != null) {
            cmd.add(connectStandalone);
        } else {
            // Fall back to running via Java main
            cmd.add("java");
            if (debug) {
                cmd.add("-Dlog4j.root.loglevel=DEBUG");
            }
            cmd.add("-cp");
            cmd.add(System.getProperty("java.class.path"));
            cmd.add("org.apache.kafka.connect.cli.ConnectStandalone");
        }

        cmd.add(workerCfgPath.toString());
        cmd.add(connectorCfgPath.toString());
        return cmd;
    }

    private String findConnectStandalone() {
        // Check KAFKA_HOME env
        String kafkaHome = System.getenv("KAFKA_HOME");
        if (kafkaHome != null) {
            Path script = Path.of(kafkaHome, "bin", "connect-standalone.sh");
            if (Files.isExecutable(script)) {
                return script.toString();
            }
        }
        // Check PATH
        String pathEnv = System.getenv("PATH");
        if (pathEnv != null) {
            for (String dir : pathEnv.split(":")) {
                Path script = Path.of(dir, "connect-standalone.sh");
                if (Files.isExecutable(script)) {
                    return script.toString();
                }
            }
        }
        return null;
    }
}
