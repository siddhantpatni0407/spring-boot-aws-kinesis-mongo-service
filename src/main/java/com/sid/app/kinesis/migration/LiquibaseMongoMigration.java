package com.sid.app.kinesis.migration;

import static com.sid.app.kinesis.constants.AppConstants.Config.DEFAULT_ENABLED;
import static com.sid.app.kinesis.constants.AppConstants.Config.ENABLED;
import static com.sid.app.kinesis.constants.AppConstants.Config.LIQUIBASE_PREFIX;
import static com.sid.app.kinesis.constants.AppConstants.Config.TRUE;

import com.sid.app.kinesis.util.LogMasker;
import liquibase.Contexts;
import liquibase.LabelExpression;
import liquibase.Liquibase;
import liquibase.database.Database;
import liquibase.database.DatabaseFactory;
import liquibase.resource.ClassLoaderResourceAccessor;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.InitializingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

/**
 * Applies the Liquibase changelog (collections and indexes) to MongoDB.
 *
 * <p>Why this class exists instead of Spring Boot's built-in Liquibase auto-configuration: that
 * auto-configuration needs a JDBC DataSource, and MongoDB has none. The {@code liquibase-mongodb} extension lets
 * Liquibase talk to MongoDB directly through a {@code mongodb://} URL, so we call the Liquibase API ourselves.
 *
 * <p>When does it run? {@link #afterPropertiesSet()} is called while Spring creates this bean. All beans
 * are created before Spring starts the Kinesis consumer ({@code SmartLifecycle}), so the schema is always ready
 * before the first record is processed.
 */
@Slf4j
@Component
@RequiredArgsConstructor
@ConditionalOnProperty(prefix = LIQUIBASE_PREFIX, name = ENABLED, havingValue = TRUE, matchIfMissing = DEFAULT_ENABLED)
public class LiquibaseMongoMigration implements InitializingBean {

    private final MigrationProperties properties;

    @Override
    public void afterPropertiesSet() {
        String maskedUrl = LogMasker.maskUri(properties.url());
        log.info("Liquibase: applying changelog '{}' to {}", properties.changeLog(), maskedUrl);
        long start = System.currentTimeMillis();

        ClassLoaderResourceAccessor resourceAccessor = new ClassLoaderResourceAccessor();
        try (Database database = DatabaseFactory.getInstance()
                .openDatabase(properties.url(), null, null, null, null, null, null, resourceAccessor);
                Liquibase liquibase = new Liquibase(properties.changeLog(), resourceAccessor, database)) {

            liquibase.update(new Contexts(), new LabelExpression());
            log.info("Liquibase: database is up to date ({} ms)", System.currentTimeMillis() - start);
        } catch (Exception e) {
            // Without the schema the service must not start, fail fast with a clear message.
            log.error("Liquibase: migration FAILED for {}", maskedUrl, e);
            throw new IllegalStateException("Liquibase migration failed, see the log above", e);
        }
    }
}
