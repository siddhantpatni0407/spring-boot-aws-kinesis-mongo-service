package com.sid.app.kinesis.model;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

@DisplayName("FailedRecordDocument")
class FailedRecordDocumentTest {

    @Test
    @DisplayName("the id is shardId:sequenceNumber, so a replayed bad record overwrites itself")
    void constructor_buildsIdFromShardAndSequenceNumber() {
        FailedRecordDocument document = new FailedRecordDocument("shardId-000000000000", "4966", "{bad", "reason");

        assertThat(document.getId()).isEqualTo("shardId-000000000000:4966");
    }

    @Test
    @DisplayName("payload, reason and origin are kept, and the time of failure is set")
    void constructor_keepsValues() {
        FailedRecordDocument document = new FailedRecordDocument("shard-1", "77", "{bad", "Unrecognized token");

        assertThat(document.getShardId()).isEqualTo("shard-1");
        assertThat(document.getSequenceNumber()).isEqualTo("77");
        assertThat(document.getRawPayload()).isEqualTo("{bad");
        assertThat(document.getReason()).isEqualTo("Unrecognized token");
        assertThat(document.getFailedAt()).isNotNull();
    }
}
