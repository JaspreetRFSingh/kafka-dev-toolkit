package com.connectdevkit.dashboard;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Kafka Connect DevKit Dashboard.
 *
 * <p>A Spring Boot REST API that proxies the Kafka Connect REST API and
 * aggregates status from multiple Connect clusters for a unified view.
 *
 * <p>Start with:
 * <pre>
 *   mvn spring-boot:run -pl dashboard
 *   # or
 *   java -jar dashboard/target/connect-devkit-dashboard-0.1.0.jar
 * </pre>
 *
 * <p>Configure target clusters via application.properties:
 * <pre>
 *   dashboard.clusters[0].name=production
 *   dashboard.clusters[0].url=http://kafka-connect-prod:8083
 *   dashboard.clusters[1].name=staging
 *   dashboard.clusters[1].url=http://kafka-connect-stage:8083
 * </pre>
 */
@SpringBootApplication
@EnableScheduling
public class DashboardApplication {

    public static void main(String[] args) {
        SpringApplication.run(DashboardApplication.class, args);
    }
}
