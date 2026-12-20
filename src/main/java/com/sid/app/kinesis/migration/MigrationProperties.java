package com.sid.app.kinesis.migration;

import static com.sid.app.kinesis.constants.AppConstants.Config.LIQUIBASE_PREFIX;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Typed view of the {@code demo.liquibase.*} block in {@code application.yml}.
 *
 * @param enabled   run the Liquibase changelog at startup
 * @param changeLog classpath location of the master changelog, for example db/changelog/db.changelog-master.xml
 * @param url       MongoDB URL for Liquibase, must contain the database name
 */
@ConfigurationProperties(prefix = LIQUIBASE_PREFIX)
public record MigrationProperties(boolean enabled, String changeLog, String url) {

    /** The generated toString() would print the password inside the URL, so it is not used. */
    @Override
    public String toString() {
        return "MigrationProperties[enabled=" + enabled + ", changeLog=" + changeLog + "]";
    }
}
