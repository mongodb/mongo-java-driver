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
import com.mongodb.client.model.vault.EncryptOptions;
import com.mongodb.client.vault.ClientEncryption;
import com.mongodb.ClientEncryptionSettings;
import com.mongodb.MongoClientSettings;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.gridfs.GridFSBucket;
import com.mongodb.client.gridfs.GridFSBuckets;
import com.mongodb.client.model.vault.EncryptOptions;
import com.mongodb.client.vault.ClientEncryption;
import com.mongodb.internal.build.MongoDriverVersion;
import com.mongodb.internal.client.DriverInformation;
import com.mongodb.internal.connection.ClientMetadata;
import com.mongodb.internal.telemetry.TelemetrySamplerDemoBackgroundJob;
import org.bson.BsonString;
import org.bson.Document;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;

import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The driver-internal feature labels. Every label rides the single public registration path: the call sites hold a handle on the
 * shared driver-internal info object, and the latch site appends that object to the client metadata of the using client. A label
 * reports only on clients that really used the feature. The transaction bodies carry no operation, so the tests need no
 * transaction-capable server. The latch sites are client-side.
 */
// The class runs in method order. The construction-attachment tests run first, so the process latches are still clean and their
// empty-label assertions are exact.
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
public class TelemetryFeatureLabelsTest {

    private static List<String> labels(final MongoClient client) {
        ClientMetadata metadata = ((MongoClientImpl) client).getCluster().getClientMetadata();
        return TelemetrySamplerDemoBackgroundJob.latchedLabels(metadata);
    }

    // The internal handles live on one shared info object, and a latch never clears. A fresh client captures no info object, so the
    // empty assertions below are exact. A client that used a feature captures the shared object, so its line lists every latched
    // internal label of the process. The positive assertions check membership, not the size of the latched subset.

    @Test
    public void aWatchCallLatchesChangeStreams() {
        try (MongoClient client = MongoClients.create()) {
            client.watch();
            client.getDatabase("db").watch();
            client.getDatabase("db").getCollection("coll").watch();
            assertTrue(labels(client).contains("changeStreams"));
        }
    }

    @Test
    @Order(2)
    public void aGridFsBucketCreationLatchesNothing() {
        try (MongoClient client = MongoClients.create()) {
            GridFSBucket bucket = GridFSBuckets.create(client.getDatabase("db"));
            bucket.getBucketName();
            assertEquals(List.of(), labels(client));
        }
    }

    @Test
    public void theFirstGridFsBucketOperationLatchesGridFs() {
        try (MongoClient client = MongoClients.create()) {
            GridFSBucket bucket = GridFSBuckets.create(client.getDatabase("db"));
            // find is lazy: the call counts as the first bucket operation, and it needs no server.
            bucket.find();
            assertTrue(labels(client).contains("gridfs"));
        }
    }

    @Test
    public void withTransactionLatchesConvTxn() {
        try (MongoClient client = MongoClients.create()) {
            try (ClientSession session = client.startSession()) {
                session.withTransaction(() -> null);
            }
            assertTrue(labels(client).contains("convTxn"));
        }
    }

    @Test
    public void startTransactionWithoutTheWrapperLatchesCoreTxn() {
        try (MongoClient client = MongoClients.create()) {
            try (ClientSession session = client.startSession()) {
                session.startTransaction();
                session.abortTransaction();
            }
            assertTrue(labels(client).contains("coreTxn"));
        }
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
            List<String> labels = labels(client);
            assertTrue(labels.contains("convTxn"));
            assertTrue(labels.contains("coreTxn"));
        }
    }

    @Test
    public void repeatedUseKeepsTheLatchAndAddsNothing() {
        try (MongoClient client = MongoClients.create()) {
            try (ClientSession session = client.startSession()) {
                session.withTransaction(() -> null);
                session.withTransaction(() -> null);
                session.withTransaction(() -> null);
            }
            assertTrue(labels(client).contains("convTxn"));
        }
    }

    @Test
    public void theComponentEntryIsSeparateFromTheInitialDriverEntry() {
        try (MongoClient client = MongoClients.create()) {
            GridFSBuckets.create(client.getDatabase("db"));
            ClientMetadata metadata = ((MongoClientImpl) client).getCluster().getClientMetadata();
            List<DriverInformation> entries = metadata.readDriverInformationList(l -> l);
            // The component entry carries the java driver name and version with no platform, so it is not value-equal to the
            // initial driver entry, which carries the platform. It lands as its own list entry.
            assertEquals(3, entries.size());
            DriverInformation componentEntry = entries.get(2);
            assertEquals(MongoDriverVersion.NAME, componentEntry.getDriverName());
            assertEquals(MongoDriverVersion.VERSION, componentEntry.getDriverVersion());
            assertNull(componentEntry.getDriverPlatform());
        }
    }

    @Test
    public void twoClientsStayIsolatedPerComponent() {
        try (MongoClient clientA = MongoClients.create(); MongoClient clientB = MongoClients.create()) {
            clientA.getDatabase("db").getCollection("coll").watch();
            // Client B used no feature. Its list holds no internal entry, so the label does not bleed across.
            assertEquals(List.of(), labels(clientB));
            assertTrue(labels(clientA).contains("changeStreams"));
        }
    }

    @Test
    public void theUnnamedEntryIsAttachedOncePerClientList() {
        try (MongoClient client = MongoClients.create()) {
            client.getDatabase("db").getCollection("coll").watch();
            client.getDatabase("db").watch();
            client.watch();
            // The components append at construction. The value dedup keeps one unnamed entry, next to the initial entry and the
            // client entry. The merge-clone keeps the size stable across the appends.
            ClientMetadata metadata = ((MongoClientImpl) client).getCluster().getClientMetadata();
            assertEquals(3, (int) metadata.readDriverInformationList(List::size));
        }
    }

    @Test
    @Order(1)
    public void aConstructedButNeverUsedBucketReportsNoLabels() {
        try (MongoClient client = MongoClients.create()) {
            GridFSBucket bucket = GridFSBuckets.create(client.getDatabase("db"));
            // The bucket construction appends the component info object. appendMetadata does not mean use: no label ships.
            assertEquals(3, (int) ((MongoClientImpl) client).getCluster().getClientMetadata()
                    .readDriverInformationList(List::size));
            assertEquals(List.of(), labels(client));
            bucket.getBucketName();
            assertEquals(List.of(), labels(client));
        }
    }

    @Test
    public void theDatabaseExposesTheOwningClient() {
        try (MongoClient client = MongoClients.create()) {
            assertTrue(client == client.getDatabase("db").getClient());
            // The GridFS route goes through getClient.
            GridFSBucket bucket = GridFSBuckets.create(client.getDatabase("db"));
            bucket.find();
            assertTrue(labels(client).contains("gridfs"));
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    public void csfleLatchesThroughTheKeyVaultClient() {
        try (MongoClient keyVaultClient = MongoClients.create(MongoClientSettings.builder()
                .applyToClusterSettings(b -> b.serverSelectionTimeout(200, TimeUnit.MILLISECONDS))
                .build())) {
            ClientEncryptionSettings settings = ClientEncryptionSettings.builder()
                    .keyVaultMongoClientSettings(MongoClientSettings.builder().build())
                    .keyVaultNamespace("admin.datakeys")
                    .kmsProviders(Collections.singletonMap("local", new Document("key", new byte[96])))
                    .build();
            try (ClientEncryption encryption = new ClientEncryptionImpl(keyVaultClient, settings)) {
                assertThrows(Exception.class, () -> encryption.encrypt(new BsonString("value"),
                        new EncryptOptions("AEAD_AES_256_CBC_HMAC_SHA_512-Deterministic")));
                // The latch site runs before the server round trip. The label lands on the key vault client.
                assertTrue(labels(keyVaultClient).contains("csfle"));
            }
        }
    }

    @Test
    @Order(1)
    public void aPlainSessionLatchesNothing() {
        try (MongoClient client = MongoClients.create()) {
            try (ClientSession session = client.startSession()) {
                assertFalse(session.hasActiveTransaction());
            }
            assertEquals(List.of(), labels(client));
        }
    }
}
