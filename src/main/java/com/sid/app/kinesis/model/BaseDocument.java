package com.sid.app.kinesis.model;

import static com.sid.app.kinesis.constants.AppConstants.Mongo.FIELD_CREATED_AT;
import static com.sid.app.kinesis.constants.AppConstants.Mongo.FIELD_UPDATED_AT;

import java.time.Instant;

import lombok.Getter;
import lombok.NoArgsConstructor;
import org.springframework.data.mongodb.core.mapping.Field;

/**
 * Base class of every document stored in MongoDB. It carries the two audit timestamps:
 *
 * <ul>
 *   <li>{@code created_at}: when the document was inserted the FIRST time. Never changes afterwards.
 *   <li>{@code updated_at}: when the document was written the LAST time. Changes on every write.
 * </ul>
 *
 * <p>Do not set them by hand and do not save documents with a plain {@code repository.save()}: a plain save would
 * replace the whole document and therefore reset {@code created_at} (this matters because a document is updated again and again, for example every time a new event of the
 * same device arrives). All writes go through {@code TimestampedMongoWriter}, which keeps {@code created_at} and
 * refreshes {@code updated_at}.
 *
 * <p>In MongoDB the fields are called {@code created_at} / {@code updated_at}. The REST API returns them as
 * {@code createdAt} / {@code updatedAt} like every other field.
 */
@Getter
@NoArgsConstructor
public abstract class BaseDocument {

    @Field(FIELD_CREATED_AT)
    private Instant createdAt;

    @Field(FIELD_UPDATED_AT)
    private Instant updatedAt;

    /**
     * Called by {@code TimestampedMongoWriter} right before the document is written.
     *
     * @param now the one timestamp used for the whole write operation
     */
    public void touch(Instant now) {
        if (createdAt == null) {
            // Only a value for a brand new object. For a document that already exists in MongoDB the writer ignores
            // this value and keeps the stored created_at (see TimestampedMongoWriter).
            createdAt = now;
        }
        updatedAt = now;
    }
}
