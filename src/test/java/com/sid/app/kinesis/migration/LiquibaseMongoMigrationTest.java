package com.sid.app.kinesis.migration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

@DisplayName("LiquibaseMongoMigration")
class LiquibaseMongoMigrationTest {

    @Test
    @DisplayName("a migration that cannot run stops the start of the service with a clear message")
    void afterPropertiesSet_unusableUrl_failsFast() {
        MigrationProperties properties = new MigrationProperties(true, "db/changelog/db.changelog-master.xml",
                "not-a-database-url://nowhere");
        LiquibaseMongoMigration migration = new LiquibaseMongoMigration(properties);

        assertThatThrownBy(migration::afterPropertiesSet)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Liquibase migration failed");
    }

    @Test
    @DisplayName("the password inside the URL never appears in the exception message")
    void afterPropertiesSet_failure_doesNotLeakPassword() {
        MigrationProperties properties = new MigrationProperties(true, "db/changelog/db.changelog-master.xml",
                "not-a-database-url://admin:topsecret@nowhere");
        LiquibaseMongoMigration migration = new LiquibaseMongoMigration(properties);

        assertThatThrownBy(migration::afterPropertiesSet).satisfies(error -> assertThat(error.getMessage())
                .doesNotContain("topsecret"));
    }

    @Test
    @DisplayName("toString of the settings does not print the URL (it may contain a password)")
    void migrationProperties_toString_hidesUrl() {
        MigrationProperties properties = new MigrationProperties(true, "db/changelog/db.changelog-master.xml",
                "mongodb://admin:topsecret@localhost/db");

        assertThat(properties.toString()).doesNotContain("topsecret").contains("changeLog=");
    }
}
