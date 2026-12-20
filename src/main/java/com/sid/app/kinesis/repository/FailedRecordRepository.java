package com.sid.app.kinesis.repository;

import com.sid.app.kinesis.model.FailedRecordDocument;
import org.springframework.data.mongodb.repository.MongoRepository;

public interface FailedRecordRepository extends MongoRepository<FailedRecordDocument, String> {
}
