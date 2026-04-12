# Release Notes

## v0.1.0 (April 2026)

### SDK
- Base classes for source/sink connectors and SMTs
- Annotation-driven connector discovery (`@KafkaSourceConnector`, `@KafkaSinkConnector`, `@SmtTransform`)
- `ConnectorConfig` builder with type-safe getters
- `ConfigDefinition` schema with required/optional definitions
- `OffsetManager` for managing source connector offsets
- `ConfigGenerator` for exporting config to YAML/JSON

### TestKit
- `EmbeddedKafkaCluster` with Testcontainers support
- `ConnectTestCluster` with real Connect worker lifecycle management
- `ConnectTestExtension` for JUnit 5 integration (field injection + parameter resolution)
- `ConnectorAssertions` for RUNNING/FAILED state and topic record count assertions

### CLI (`kot`)
- `kot new` — scaffold a new connector project (Maven or Gradle)
- `kot run` — launch a standalone Connect worker from properties file
- `kot deploy` — deploy connector via REST API with `--wait` and `--update` flags
- `kot status` — list/describe connectors with color-coded state and `--watch` mode

### Dashboard
- Spring Boot web application with REST API
- Multi-cluster support via `dashboard.clusters[*]` config
- Auto-refreshing web UI showing connector states and task counts

### Examples
- `FileSourceConnector` — tails a file, tracks offset, handles log rotation
- `HttpSinkConnector` — POSTs records to HTTP endpoint with auth + retry
