package com.sid.app.kinesis.config;

import com.sid.app.kinesis.migration.MigrationProperties;
import com.sid.app.kinesis.util.LogMasker;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

/**
 * Prints the effective configuration once the application is fully started. When something does not work,
 * this block is the first thing to read: it shows which stream, endpoint and database are really in use.
 * Secrets are never printed.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class StartupLogger {

    private final KinesisProperties kinesis;
    private final MigrationProperties migration;

    @EventListener(ApplicationReadyEvent.class)
    public void logConfiguration() {
        log.info("==================== Application ready ====================");
        log.info("Kinesis consumer enabled : {}", kinesis.enabled());
        if (kinesis.enabled()) {
            log.info("Kinesis settings         : {}", kinesis);
            log.info("Lease table (DynamoDB)   : {}", kinesis.applicationName());
        }
        log.info("Liquibase                : enabled={} changelog={}", migration.enabled(), migration.changeLog());
        log.info("MongoDB (Liquibase URL)  : {}", LogMasker.maskUri(migration.url()));
        log.info("===========================================================");
    }
}
