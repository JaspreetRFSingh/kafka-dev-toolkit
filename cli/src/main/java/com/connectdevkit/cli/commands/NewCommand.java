package com.connectdevkit.cli.commands;

import com.connectdevkit.cli.scaffolding.TemplateGenerator;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;
import picocli.CommandLine.Parameters;

import java.nio.file.Path;
import java.util.concurrent.Callable;

/**
 * Scaffolds a new connector project.
 *
 * <pre>
 *   kot new my-connector
 *   kot new my-connector --type sink --package com.example
 * </pre>
 */
@Command(
    name = "new",
    description = "Create a new Kafka Connect connector project"
)
public class NewCommand implements Callable<Integer> {

    @Parameters(index = "0", description = "Name of the connector project")
    private String connectorName;

    @Option(names = {"-t", "--type"}, description = "Connector type: source, sink, or smt", defaultValue = "source")
    private String connectorType;

    @Option(names = {"-p", "--package"}, description = "Java package name", defaultValue = "com.example")
    private String packageName;

    @Option(names = {"-o", "--output"}, description = "Output directory", defaultValue = ".")
    private String outputDir;

    @Option(names = {"--maven"}, description = "Generate Maven project (default)", defaultValue = "true")
    private boolean maven;

    @Option(names = {"--gradle"}, description = "Generate Gradle project")
    private boolean gradle;

    @Override
    public Integer call() throws Exception {
        System.out.println("Creating new " + connectorType + " connector: " + connectorName);

        Path outputPath = Path.of(outputDir).resolve(connectorName);

        TemplateGenerator generator = new TemplateGenerator(connectorName, connectorType, packageName);
        generator.generate(outputPath, maven ? "maven" : "gradle");

        System.out.println();
        System.out.println("Connector project created at: " + outputPath);
        System.out.println();
        System.out.println("Next steps:");
        System.out.println("  cd " + connectorName);
        System.out.println("  mvn compile          # Build the project");
        System.out.println("  mvn test             # Run tests");
        System.out.println("  kot run              # Run locally");

        return 0;
    }
}
