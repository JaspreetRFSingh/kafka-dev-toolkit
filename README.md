# Kafka Connect DevKit

[![Java](https://img.shields.io/badge/Java-17-ED8B00?logo=openjdk)](https://openjdk.org/)
[![Maven](https://img.shields.io/badge/Maven-3.9+-C71A36?logo=apachemaven)](https://maven.apache.org/)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)

A Spring Boot-like toolkit for building, testing, and operating Kafka Connect connectors. Provides a streamlined SDK, powerful testing utilities, and a CLI that works like a connector-focused developer tool.

## Features

- **SDK** - Base classes and annotations for building source/sink connectors and SMTs
- **TestKit** - Embedded Kafka + Connect cluster for integration tests, JUnit 5 extension
- **CLI (`kot`)** - Scaffold projects, run connectors locally, deploy to clusters, check status
- **Dashboard** - Spring Boot web UI for monitoring and managing connector deployments
- **Examples** - Reference connectors: FileSource and HTTP Sink

## Quick Start

### Create a new connector project

```bash
# Install the CLI
mvn -pl cli package -DskipTests
alias kot="java -jar cli/target/connect-devkit-cli-0.1.0.jar"

# Scaffold a new source connector
kot new file-source-connector --type source --package com.example
cd file-source-connector
mvn compile

# Run locally
kot run com.example.FileSourceConnector --config connector.properties
```

### Write a connector using the SDK

```java
@KafkaSourceConnector(name = "file-source", version = "1.0.0")
public class FileSourceConnector extends SourceConnectorBase {

    @Override
    protected Class<? extends Task> taskClass() {
        return FileSourceTask.class;
    }

    @Override
    protected List<ConfigDefinition> configDefinitions() {
        return List.of(
            ConfigDefinition.required("file.path", ConfigDefinition.Type.STRING, "Path to file"),
            ConfigDefinition.optional("poll.interval.ms", ConfigDefinition.Type.INT, 1000, "Poll interval")
        );
    }
}
```

### Integration testing with TestKit

```java
@ExtendWith(ConnectTestExtension.class)
class FileSourceConnectorTest {

    @ConnectCluster
    ConnectTestCluster cluster;

    @Test
    void shouldProduceRecordsFromFile() throws Exception {
        cluster.createConnector("file-source", Map.of(
            "connector.class", "com.example.FileSourceConnector",
            "file.path", "/tmp/test.txt",
            "topic", "output-topic"
        ));

        ConnectorAssertions.assertConnectorRunning(cluster, "file-source");
        ConnectorAssertions.assertTopicHasRecords(cluster, "output-topic", 1);
    }
}
```

## Modules

| Module | Description |
|--------|-------------|
| `sdk` | Core annotations, base classes, config builder, offset manager |
| `testkit` | Embedded Kafka + Connect cluster, JUnit 5 extension, fluent assertions |
| `cli` | `kot` CLI: new, run, deploy, status commands |
| `dashboard` | Spring Boot REST API + web UI for monitoring deployments |
| `examples` | Reference implementations: FileSourceConnector, HttpSinkConnector |

## Project Structure

```
kafka-connect-devkit/
├── sdk/
│   └── src/main/java/com/connectdevkit/sdk/
│       ├── annotation/        # @KafkaSourceConnector, @KafkaSinkConnector, @SmtTransform
│       ├── config/            # ConnectorConfig, ConfigDefinition (schema builder)
│       ├── core/              # ConnectorBase, SourceConnectorBase, SinkConnectorBase, TaskBase
│       └── offset/            # OffsetManager (read/write source offsets)
├── testkit/
│   └── src/main/java/com/connectdevkit/testkit/
│       ├── ConnectTestCluster.java     # Full embedded Kafka + Connect cluster
│       ├── EmbeddedKafkaCluster.java   # Embedded Kafka broker via kafka-clients
│       ├── ConnectTestExtension.java   # JUnit 5 lifecycle extension
│       └── assertions/                 # ConnectorAssertions helper
├── cli/
│   └── src/main/java/com/connectdevkit/cli/
│       ├── ConnectCli.java             # Main entry point
│       ├── commands/                   # new, run, deploy, status
│       └── scaffolding/               # TemplateGenerator for project scaffolding
├── dashboard/
│   └── src/main/java/com/connectdevkit/dashboard/
│       ├── DashboardApplication.java   # Spring Boot main
│       ├── controller/                 # REST controllers
│       ├── service/                    # ConnectClusterService
│       └── model/                      # ConnectorInfo, ClusterStatus
└── examples/
    └── src/main/java/com/connectdevkit/examples/
        ├── file/                       # FileSourceConnector + FileSourceTask
        └── http/                       # HttpSinkConnector + HttpSinkTask
```

## Development

```bash
# Build all modules
mvn clean package -DskipTests

# Run tests
mvn test

# Run the dashboard
cd dashboard && mvn spring-boot:run
# Open http://localhost:8080
```

## License

Apache License 2.0
