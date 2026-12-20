package com.sid.app.kinesis.repository;

import static com.sid.app.kinesis.constants.AppConstants.Mongo.DUPLICATE_KEY_ERROR_CODE;
import static com.sid.app.kinesis.constants.AppConstants.Mongo.FIELD_CREATED_AT;
import static com.sid.app.kinesis.constants.AppConstants.Mongo.FIELD_ID;

import java.time.Instant;
import java.util.Collection;
import java.util.List;

import com.mongodb.bulk.BulkWriteError;
import com.mongodb.bulk.BulkWriteResult;
import com.sid.app.kinesis.model.BaseDocument;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.bson.Document;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.mongodb.BulkOperationException;
import org.springframework.data.mongodb.core.BulkOperations;
import org.springframework.data.mongodb.core.BulkOperations.BulkMode;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.stereotype.Component;

/**
 * The ONE place that writes documents into MongoDB. Every write is an "upsert": MongoDB looks for a document with the
 * same {@code _id}; if it exists it is UPDATED, if not it is INSERTED. The writer also guarantees the audit
 * timestamps:
 *
 * <table>
 *   <caption>What happens to the timestamps</caption>
 *   <tr><th>Situation</th><th>created_at</th><th>updated_at</th></tr>
 *   <tr><td>document does not exist yet (insert)</td><td>now</td><td>now</td></tr>
 *   <tr><td>document exists (update)</td><td>unchanged</td><td>now</td></tr>
 * </table>
 *
 * <p><b>Why not Spring Data's {@code @CreatedDate} / {@code save()}?</b> Our ids are assigned by us (for example the
 * deviceId), so Spring cannot tell an insert from an update and would never fill {@code created_at}. And a plain
 * {@code save()} replaces the whole document, which would overwrite {@code created_at} with a new value on every
 * update.
 *
 * <p><b>How it works:</b> one MongoDB bulk "upsert" per document. {@code $set} writes every field except
 * {@code created_at}, {@code $setOnInsert} writes {@code created_at} only if the document is new. MongoDB decides
 * atomically, so two instances writing the same document at the same time cannot break it.
 *
 * <p>Reading stays with the normal Spring Data repositories.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class TimestampedMongoWriter {

    private final MongoTemplate mongoTemplate;

    /** Writes one document, see {@link #upsertAll}. */
    public <T extends BaseDocument> void upsert(T document, Class<T> type) {
        upsertAll(List.of(document), type);
    }

    /**
     * Inserts or updates all documents in ONE round trip to MongoDB. The stored document is always replaced by the
     * given one (no "newer" check).
     *
     * @param documents the documents, each with its id already set (_id)
     * @param type      the document class, decides the collection
     */
    public <T extends BaseDocument> void upsertAll(Collection<T> documents, Class<T> type) {
        write(documents, type, null);
    }

    /**
     * Inserts or updates all documents, but an existing document is only updated when the new one is NOT OLDER.
     * This protects against out-of-order delivery: an old event that arrives late (for example Kinesis redelivers it
     * after a crash) must not overwrite a newer state.
     *
     * <p>How the "newer" check works without a separate read: the update only matches when
     * {@code _id == id AND versionField <= new value}. If the stored document is newer it does not match, MongoDB then
     * tries to INSERT a document with that {@code _id}, and that fails with "duplicate key" (error 11000). That error
     * is expected here and simply means "stored state is newer, nothing to do". All other errors are thrown.
     *
     * @param documents    the documents, each with its id already set (_id)
     * @param type         the document class, decides the collection
     * @param versionField the field that tells which document is newer, for example {@code eventTimestamp}
     */
    public <T extends BaseDocument> void upsertIfNewer(Collection<T> documents, Class<T> type, String versionField) {
        write(documents, type, versionField);
    }

    private <T extends BaseDocument> void write(Collection<T> documents, Class<T> type, String versionField) {
        if (documents.isEmpty()) {
            return;
        }
        // One timestamp for the whole batch: all documents of a batch get exactly the same updated_at.
        Instant now = Instant.now();

        // UNORDERED: MongoDB may run the operations in parallel and one failing document does not stop the others.
        BulkOperations bulk = mongoTemplate.bulkOps(BulkMode.UNORDERED, type);
        for (T document : documents) {
            document.touch(now);

            // Let Spring turn the Java object into the MongoDB document (field names, @Field, dates, ...).
            Document body = new Document();
            mongoTemplate.getConverter().write(document, body);
            Object id = body.get(FIELD_ID);

            // $set    : everything except _id (cannot be set) and created_at (must survive an update)
            // $setOnInsert: created_at, applied only when the upsert creates a new document
            Update update = new Update();
            body.forEach((field, value) -> {
                if (!FIELD_ID.equals(field) && !FIELD_CREATED_AT.equals(field)) {
                    update.set(field, value);
                }
            });
            update.setOnInsert(FIELD_CREATED_AT, now);

            Criteria match = Criteria.where(FIELD_ID).is(id);
            if (versionField != null) {
                match = match.and(versionField).lte(body.get(versionField));
            }
            bulk.upsert(Query.query(match), update);
        }

        int skipped = execute(bulk, versionField != null);
        log.debug("Wrote {} document(s) into {}: skipped as outdated={}",
                documents.size(), mongoTemplate.getCollectionName(type), skipped);
    }

    /**
     * Runs the bulk write.
     *
     * @param duplicateMeansOutdated true when "duplicate key" is the expected answer for a document that is older than
     *                               the stored one (see {@link #upsertIfNewer})
     * @return how many documents were skipped because the stored one was newer
     */
    private int execute(BulkOperations bulk, boolean duplicateMeansOutdated) {
        try {
            BulkWriteResult result = bulk.execute();
            log.trace("Bulk result: inserted={}, updated={}", result.getUpserts().size(), result.getModifiedCount());
            return 0;
        } catch (BulkOperationException e) {
            // Other documents of the batch were written, only the failed ones are listed in the exception.
            List<BulkWriteError> errors = e.getErrors();
            boolean onlyOutdated = duplicateMeansOutdated && !errors.isEmpty()
                    && errors.stream().allMatch(error -> error.getCode() == DUPLICATE_KEY_ERROR_CODE);
            if (!onlyOutdated) {
                throw e;
            }
            log.debug("Ignored {} outdated event(s): a newer state is already stored", errors.size());
            return errors.size();
        } catch (DuplicateKeyException e) {
            if (!duplicateMeansOutdated) {
                throw e;
            }
            log.debug("Ignored an outdated event: a newer state is already stored");
            return 1;
        }
    }
}
