/*
 * Copyright 2008-present MongoDB, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.mongodb.client.internal;

import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.gridfs.GridFSBucket;
import com.mongodb.client.gridfs.GridFSBuckets;
import com.mongodb.internal.telemetry.TelemetryFeatures;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The driver-internal feature labels. Every label rides the single public registration path: the call sites hold a handle from
 * MongoDriverInformation.register and call used() on first real use. Registration alone never counts as use. The transaction bodies
 * carry no operation, so the tests need no transaction-capable server. The latch sites are client-side.
 */
public class TelemetryFeatureLabelsTest {

    @BeforeEach
    @AfterEach
    public void resetLabels() {
        TelemetryFeatures.resetForTest();
    }

    @Test
    public void aWatchCallLatchesChangeStreams() {
        try (MongoClient client = MongoClients.create()) {
            client.watch();
            client.getDatabase("db").watch();
            client.getDatabase("db").getCollection("coll").watch();
        }
        List<String> labels = TelemetryFeatures.latchedLabels();
        assertEquals(1, labels.size());
        assertTrue(labels.contains("changeStreams"));
    }

    @Test
    public void aGridFsBucketCreationLatchesNothing() {
        try (MongoClient client = MongoClients.create()) {
            GridFSBucket bucket = GridFSBuckets.create(client.getDatabase("db"));
            bucket.getBucketName();
        }
        assertEquals(List.of(), TelemetryFeatures.latchedLabels());
    }

    @Test
    public void theFirstGridFsBucketOperationLatchesGridFs() {
        try (MongoClient client = MongoClients.create()) {
            GridFSBucket bucket = GridFSBuckets.create(client.getDatabase("db"));
            // find is lazy: the call counts as the first bucket operation, and it needs no server.
            bucket.find();
        }
        List<String> labels = TelemetryFeatures.latchedLabels();
        assertEquals(1, labels.size());
        assertTrue(labels.contains("gridfs"));
    }

    @Test
    public void withTransactionLatchesConvTxnOnly() {
        try (MongoClient client = MongoClients.create()) {
            try (ClientSession session = client.startSession()) {
                session.withTransaction(() -> null);
            }
        }
        List<String> labels = TelemetryFeatures.latchedLabels();
        assertTrue(labels.contains("convTxn"));
        assertFalse(labels.contains("coreTxn"));
    }

    @Test
    public void startTransactionWithoutTheWrapperLatchesCoreTxnOnly() {
        try (MongoClient client = MongoClients.create()) {
            try (ClientSession session = client.startSession()) {
                session.startTransaction();
                session.abortTransaction();
            }
        }
        List<String> labels = TelemetryFeatures.latchedLabels();
        assertTrue(labels.contains("coreTxn"));
        assertFalse(labels.contains("convTxn"));
    }

    @Test
    public void aNestedStartTransactionInsideTheWrapperLatchesBoth() {
        try (MongoClient client = MongoClients.create()) {
            try (ClientSession session = client.startSession()) {
                session.withTransaction(() -> {
                    try {
                        // The server forbids a nested transaction on the same session. The invocation still latches coreTxn.
                        session.startTransaction();
                    } catch (IllegalStateException expected) {
                    }
                    return null;
                });
            }
        }
        List<String> labels = TelemetryFeatures.latchedLabels();
        assertTrue(labels.contains("convTxn"));
        assertTrue(labels.contains("coreTxn"));
    }

    @Test
    public void repeatedUseKeepsTheLatchAndAddsNothing() {
        try (MongoClient client = MongoClients.create()) {
            try (ClientSession session = client.startSession()) {
                session.withTransaction(() -> null);
                session.withTransaction(() -> null);
                session.withTransaction(() -> null);
            }
        }
        List<String> labels = TelemetryFeatures.latchedLabels();
        assertEquals(1, labels.size());
        assertTrue(labels.contains("convTxn"));
    }

    @Test
    public void aPlainSessionLatchesNothing() {
        try (MongoClient client = MongoClients.create()) {
            try (ClientSession session = client.startSession()) {
                assertFalse(session.hasActiveTransaction());
            }
        }
        assertEquals(List.of(), TelemetryFeatures.latchedLabels());
    }
}
