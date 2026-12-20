package com.sid.app.kinesis;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

/**
 * Entry point.
 *
 * <p>Startup order (see the README for the full picture):
 * <ol>
 *   <li>Spring creates the AWS clients ({@code config/AwsClientsConfig}).
 *   <li>{@code migration/LiquibaseMongoMigration} applies the Liquibase changelog to MongoDB.
 *   <li>{@code consumer/KinesisConsumerLifecycle} starts the KCL Scheduler on its own thread.
 *   <li>KCL calls our {@code DeviceEventRecordProcessor} for every shard it owns.
 * </ol>
 */
@SpringBootApplication
@ConfigurationPropertiesScan // finds KinesisProperties and MigrationProperties ("demo.*" settings)
public class KinesisDemoApplication {

    public static void main(String[] args) {
        SpringApplication.run(KinesisDemoApplication.class, args);
    }
}
