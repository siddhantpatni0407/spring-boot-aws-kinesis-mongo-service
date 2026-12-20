package com.sid.app.kinesis.repository;

import java.util.List;

import com.sid.app.kinesis.model.DeviceEventDocument;
import org.springframework.data.domain.Pageable;
import org.springframework.data.mongodb.repository.MongoRepository;

/** Spring Data generates the implementation. Query methods are derived from their names. */
public interface DeviceEventRepository extends MongoRepository<DeviceEventDocument, String> {

    /** Newest events of one device first (uses the idx_device_time index created by Liquibase). */
    List<DeviceEventDocument> findByDeviceIdOrderByEventTimestampDesc(String deviceId, Pageable pageable);
}
