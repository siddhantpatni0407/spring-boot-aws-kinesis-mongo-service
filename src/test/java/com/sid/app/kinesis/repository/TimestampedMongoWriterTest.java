package com.sid.app.kinesis.repository;

import static com.sid.app.kinesis.constants.AppConstants.Mongo.FIELD_EVENT_TIMESTAMP;
import static com.sid.app.kinesis.testsupport.TestEvents.DEVICE_1;
import static com.sid.app.kinesis.testsupport.TestEvents.T1;
import static com.sid.app.kinesis.testsupport.TestEvents.event;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.util.Date;
import java.util.List;
import java.util.Set;

import com.mongodb.MongoBulkWriteException;
import com.mongodb.ServerAddress;
import com.mongodb.bulk.BulkWriteError;
import com.mongodb.bulk.BulkWriteResult;
import com.sid.app.kinesis.model.DeviceEventDocument;
import org.bson.BsonDocument;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.mongodb.BulkOperationException;
import org.springframework.data.mongodb.core.BulkOperations;
import org.springframework.data.mongodb.core.BulkOperations.BulkMode;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.convert.MongoConverter;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;

/**
 * The query and update that the writer sends, and how it reacts to MongoDB errors. MongoDB is a mock here: the real
 * behaviour (insert, update, created_at kept, outdated event ignored) is proven in TimestampedMongoWriterIT.
 */
@ExtendWith(MockitoExtension.class)
@DisplayName("TimestampedMongoWriter (query and error handling)")
class TimestampedMongoWriterTest {

    private static final int DUPLICATE_KEY = 11000;
    private static final int OTHER_ERROR = 121;

    @Mock
    private MongoTemplate mongoTemplate;

    @Mock
    private MongoConverter converter;

    @Mock
    private BulkOperations bulkOperations;

    @Mock
    private BulkWriteResult bulkResult;

    private TimestampedMongoWriter writer;

    @BeforeEach
    void setUp() {
        writer = new TimestampedMongoWriter(mongoTemplate);
    }

    /** The mocks every writing test needs. */
    private void mongoIsReachable() {
        when(mongoTemplate.bulkOps(BulkMode.UNORDERED, DeviceEventDocument.class)).thenReturn(bulkOperations);
        when(mongoTemplate.getConverter()).thenReturn(converter);
        // The converter turns the Java object into a BSON document. The real one is Spring's, here a fixed one.
        doAnswer(invocation -> {
            Document sink = invocation.getArgument(1);
            sink.put("_id", DEVICE_1);
            sink.put("batteryLevel", 90);
            sink.put("eventTimestamp", Date.from(T1));
            sink.put("created_at", Date.from(T1));
            sink.put("updated_at", Date.from(T1));
            return null;
        }).when(converter).write(any(), any(Bson.class));
    }

    private static DeviceEventDocument document() {
        return DeviceEventDocument.from(event("e1", DEVICE_1, 90, T1), "shard", "1");
    }

    private static BulkOperationException bulkFailure(int... errorCodes) {
        List<BulkWriteError> errors = new java.util.ArrayList<>();
        for (int i = 0; i < errorCodes.length; i++) {
            errors.add(new BulkWriteError(errorCodes[i], "error " + errorCodes[i], new BsonDocument(), i));
        }
        MongoBulkWriteException cause = new MongoBulkWriteException(BulkWriteResult.unacknowledged(), errors, null,
                new ServerAddress(), Set.of());
        return new BulkOperationException("bulk failed", cause);
    }

    @Test
    @DisplayName("the update sets all fields except created_at, which is only set when the document is new")
    void upsertAll_buildsSetAndSetOnInsert() {
        mongoIsReachable();
        when(bulkOperations.execute()).thenReturn(bulkResult);

        writer.upsertAll(List.of(document()), DeviceEventDocument.class);

        ArgumentCaptor<Query> query = ArgumentCaptor.forClass(Query.class);
        ArgumentCaptor<Update> update = ArgumentCaptor.forClass(Update.class);
        verify(bulkOperations).upsert(query.capture(), update.capture());

        assertThat(query.getValue().getQueryObject()).containsEntry("_id", DEVICE_1).hasSize(1);
        Document updateObject = update.getValue().getUpdateObject();
        assertThat(updateObject.get("$set", Document.class)).containsKeys("batteryLevel", "updated_at")
                .doesNotContainKeys("_id", "created_at");
        assertThat(updateObject.get("$setOnInsert", Document.class)).containsKey("created_at");
    }

    @Test
    @DisplayName("upsertAll has no 'newer' condition: the query only looks at the id")
    void upsertAll_queryMatchesOnlyTheId() {
        mongoIsReachable();
        when(bulkOperations.execute()).thenReturn(bulkResult);

        writer.upsertAll(List.of(document()), DeviceEventDocument.class);

        ArgumentCaptor<Query> query = ArgumentCaptor.forClass(Query.class);
        verify(bulkOperations).upsert(query.capture(), any(Update.class));
        assertThat(query.getValue().getQueryObject()).doesNotContainKey(FIELD_EVENT_TIMESTAMP);
    }

    @Test
    @DisplayName("upsertIfNewer only matches a stored document that is NOT NEWER than the new one")
    void upsertIfNewer_queryContainsVersionCondition() {
        mongoIsReachable();
        when(bulkOperations.execute()).thenReturn(bulkResult);

        writer.upsertIfNewer(List.of(document()), DeviceEventDocument.class, FIELD_EVENT_TIMESTAMP);

        ArgumentCaptor<Query> query = ArgumentCaptor.forClass(Query.class);
        verify(bulkOperations).upsert(query.capture(), any(Update.class));
        Document queryObject = query.getValue().getQueryObject();
        assertThat(queryObject).containsEntry("_id", DEVICE_1);
        assertThat(queryObject.get(FIELD_EVENT_TIMESTAMP, Document.class)).containsEntry("$lte", Date.from(T1));
    }

    @Test
    @DisplayName("writing sets created_at and updated_at on the document object")
    void upsert_setsAuditTimestampsOnTheDocument() {
        mongoIsReachable();
        when(bulkOperations.execute()).thenReturn(bulkResult);
        DeviceEventDocument document = document();

        writer.upsert(document, DeviceEventDocument.class);

        assertThat(document.getCreatedAt()).isNotNull();
        assertThat(document.getUpdatedAt()).isNotNull();
    }

    @Test
    @DisplayName("an empty list does not even talk to MongoDB")
    void upsertAll_emptyList_doesNothing() {
        writer.upsertAll(List.of(), DeviceEventDocument.class);
        writer.upsertIfNewer(List.of(), DeviceEventDocument.class, FIELD_EVENT_TIMESTAMP);

        verifyNoInteractions(mongoTemplate);
    }

    @Test
    @DisplayName("upsertIfNewer treats 'duplicate key' as 'a newer state is already stored', no exception")
    void upsertIfNewer_duplicateKey_isIgnored() {
        mongoIsReachable();
        when(bulkOperations.execute()).thenThrow(bulkFailure(DUPLICATE_KEY));

        assertThatCode(() -> writer.upsertIfNewer(List.of(document()), DeviceEventDocument.class,
                FIELD_EVENT_TIMESTAMP)).doesNotThrowAnyException();
    }

    @Test
    @DisplayName("upsertIfNewer ignores several duplicate-key errors of one batch")
    void upsertIfNewer_onlyDuplicateKeyErrors_isIgnored() {
        mongoIsReachable();
        when(bulkOperations.execute()).thenThrow(bulkFailure(DUPLICATE_KEY, DUPLICATE_KEY));

        assertThatCode(() -> writer.upsertIfNewer(List.of(document(), document()), DeviceEventDocument.class,
                FIELD_EVENT_TIMESTAMP)).doesNotThrowAnyException();
    }

    @Test
    @DisplayName("upsertIfNewer still reports every OTHER write error")
    void upsertIfNewer_otherError_isRethrown() {
        mongoIsReachable();
        BulkOperationException failure = bulkFailure(OTHER_ERROR);
        when(bulkOperations.execute()).thenThrow(failure);

        assertThatThrownBy(() -> writer.upsertIfNewer(List.of(document()), DeviceEventDocument.class,
                FIELD_EVENT_TIMESTAMP)).isSameAs(failure);
    }

    @Test
    @DisplayName("a duplicate key next to a real error is NOT ignored")
    void upsertIfNewer_duplicateKeyMixedWithOtherError_isRethrown() {
        mongoIsReachable();
        when(bulkOperations.execute()).thenThrow(bulkFailure(DUPLICATE_KEY, OTHER_ERROR));

        assertThatThrownBy(() -> writer.upsertIfNewer(List.of(document(), document()), DeviceEventDocument.class,
                FIELD_EVENT_TIMESTAMP)).isInstanceOf(BulkOperationException.class);
    }

    @Test
    @DisplayName("upsertAll never hides a duplicate key: there is no 'newer' rule that could explain it")
    void upsertAll_duplicateKey_isRethrown() {
        mongoIsReachable();
        when(bulkOperations.execute()).thenThrow(bulkFailure(DUPLICATE_KEY));

        assertThatThrownBy(() -> writer.upsertAll(List.of(document()), DeviceEventDocument.class))
                .isInstanceOf(BulkOperationException.class);
    }

    @Test
    @DisplayName("upsertIfNewer also accepts the exception type Spring uses for a single duplicate key")
    void upsertIfNewer_springDuplicateKeyException_isIgnored() {
        mongoIsReachable();
        when(bulkOperations.execute()).thenThrow(new DuplicateKeyException("E11000"));

        assertThatCode(() -> writer.upsertIfNewer(List.of(document()), DeviceEventDocument.class,
                FIELD_EVENT_TIMESTAMP)).doesNotThrowAnyException();
    }

    @Test
    @DisplayName("upsertAll rethrows Spring's DuplicateKeyException")
    void upsertAll_springDuplicateKeyException_isRethrown() {
        mongoIsReachable();
        when(bulkOperations.execute()).thenThrow(new DuplicateKeyException("E11000"));

        assertThatThrownBy(() -> writer.upsertAll(List.of(document()), DeviceEventDocument.class))
                .isInstanceOf(DuplicateKeyException.class);
    }
}
