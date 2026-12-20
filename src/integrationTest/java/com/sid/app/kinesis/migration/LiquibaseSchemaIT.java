package com.sid.app.kinesis.migration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

import java.util.List;

import com.sid.app.kinesis.support.MongoIntegrationTest;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.mongodb.core.index.IndexInfo;

/**
 * Liquibase against a real MongoDB: the application started (see the base class), so the changelog has been applied.
 */
@DisplayName("Liquibase schema (real MongoDB)")
class LiquibaseSchemaIT extends MongoIntegrationTest {

    @Autowired
    private MigrationProperties migrationProperties;

    private List<String> indexNames(String collection) {
        return mongoTemplate.indexOps(collection).getIndexInfo().stream().map(IndexInfo::getName).toList();
    }

    @Test
    @DisplayName("the collections were created at startup")
    void collectionsExist() {
        assertThat(mongoTemplate.getCollectionNames())
                .contains("device_events", "failed_records", "DATABASECHANGELOG", "DATABASECHANGELOGLOCK");
    }

    @Test
    @DisplayName("device_events has the indexes of the two queries (by device, newest first)")
    void deviceEventsIndexes() {
        assertThat(indexNames("device_events")).contains("idx_device_time", "idx_received_at");
    }

    @Test
    @DisplayName("failed_records has its index (newest failure first)")
    void failedRecordsIndexes() {
        assertThat(indexNames("failed_records")).contains("idx_failed_at");
    }

    @Test
    @DisplayName("every changeset is recorded in DATABASECHANGELOG, so it never runs twice")
    void everyChangesetIsRecorded() {
        long recorded = mongoTemplate.getCollection("DATABASECHANGELOG").countDocuments();

        assertThat(recorded).isGreaterThanOrEqualTo(5);
    }

    @Test
    @DisplayName("running the migration again changes nothing and does not fail")
    void runningTheMigrationAgain_isSafe() {
        long before = mongoTemplate.getCollection("DATABASECHANGELOG").countDocuments();

        assertThatCode(() -> new LiquibaseMongoMigration(migrationProperties).afterPropertiesSet())
                .doesNotThrowAnyException();

        assertThat(mongoTemplate.getCollection("DATABASECHANGELOG").countDocuments()).isEqualTo(before);
    }
}
