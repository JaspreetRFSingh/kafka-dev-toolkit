package com.connectdevkit.cli;

import com.connectdevkit.cli.commands.DeployCommand;
import com.connectdevkit.cli.commands.NewCommand;
import com.connectdevkit.cli.commands.RunCommand;
import com.connectdevkit.cli.commands.StatusCommand;
import picocli.CommandLine;
import picocli.CommandLine.Command;

/**
 * Main CLI entry point for the Kafka Connect DevKit.
 *
 * <p>Usage:</p>
 * <pre>
 *   kot new my-connector          # Create a new connector project
 *   kot run MyConnector.java      # Run a connector locally
 *   kot deploy config.yaml        # Deploy to a Connect cluster
 *   kot status my-connector       # Check connector status
 * </pre>
 */
@Command(
    name = "kot",
    mixinStandardHelpOptions = true,
    version = "kafka-connect-devkit 0.1.0",
    description = "Kafka Connect DevKit CLI - Build, test, and deploy Kafka Connect connectors",
    subcommands = {
        NewCommand.class,
        RunCommand.class,
        DeployCommand.class,
        StatusCommand.class
    }
)
public class ConnectCli implements Runnable {

    public static void main(String[] args) {
        int exitCode = new CommandLine(new ConnectCli()).execute(args);
        System.exit(exitCode);
    }

    @Override
    public void run() {
        System.out.println("Kafka Connect DevKit v0.1.0");
        System.out.println("Usage: kot <command> [options]");
        System.out.println();
        System.out.println("Commands:");
        System.out.println("  new     Create a new connector project");
        System.out.println("  run     Run a connector locally");
        System.out.println("  deploy  Deploy a connector to a Connect cluster");
        System.out.println("  status  Check connector status");
        System.out.println();
        System.out.println("Run 'kot <command> --help' for more information.");
    }
}
