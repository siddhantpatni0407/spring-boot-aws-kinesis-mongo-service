package com.sid.app.kinesis.support;

import static com.sid.app.kinesis.constants.AppConstants.Mongo.COLLECTION_DEVICE_EVENTS;
import static com.sid.app.kinesis.constants.AppConstants.Mongo.COLLECTION_FAILED_RECORDS;

import org.junit.jupiter.api.BeforeEach;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Testcontainers;

/**
 * Base class of the integration tests that need a REAL MongoDB (started in Docker) but no Kinesis.
 *
 * <p>The whole application starts, including the Liquibase migration. Only the Kinesis part is switched off
 * ({@code demo.kinesis.enabled=false}). All subclasses use the same settings, so Spring starts the application only
 * ONCE for all of them (context caching), which keeps the tests fast.
 *
 * <p>Without Docker the tests are skipped (not failed) and the report says so.
 */
@SpringBootTest(properties = "demo.kinesis.enabled=false")
@AutoConfigureMockMvc
@Testcontainers(disabledWithoutDocker = true)
public abstract class MongoIntegrationTest {

    private static final String DATABASE = "device_details_it";

    @Autowired
    protected MongoTemplate mongoTemplate;

    /** Points the application (and Liquibase) at the MongoDB container instead of localhost:27018 (Spring Boot 4 property: spring.mongodb.uri). */
    @DynamicPropertySource
    static void mongoProperties(DynamicPropertyRegistry registry) {
        String uri = TestContainers.mongoUri(DATABASE);
        registry.add("spring.mongodb.uri", () -> uri);
        registry.add("demo.liquibase.url", () -> uri);
    }

    /** Every test starts with empty data collections. The schema (collections, indexes) stays. */
    @BeforeEach
    void emptyDataCollections() {
        mongoTemplate.remove(new Query(), COLLECTION_DEVICE_EVENTS);
        mongoTemplate.remove(new Query(), COLLECTION_FAILED_RECORDS);
    }
}
