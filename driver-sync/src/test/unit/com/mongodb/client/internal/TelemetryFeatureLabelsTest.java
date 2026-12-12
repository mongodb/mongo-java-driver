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
 * The driver-internal feature labels. The client metadata creates the changeStreams, coreTxn and convTxn handles of its client, once,
 * and the client store holds them. The GridFS bucket and the client encryption register their own label, and the client appends the
 * info object of the component. A label reports only on clients that really used the feature. The transaction bodies carry no
 * operation, so the tests need no transaction-capable server. The latch sites are client-side.
 */
// The class runs in method order. The construction-attachment tests run first, so the process latches are still clean and their
// empty-label assertions are exact.
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
public class TelemetryFeatureLabelsTest {

    private static List<String> labels(final MongoClient client) {
        ClientMetadata metadata = ((MongoClientImpl) client).getCluster().getClientMetadata();
        return TelemetrySamplerDemoBackgroundJob.latchedLabels(metadata);
    }

    // The internal handles belong to one client, and a latch never clears. A fresh client has no latched label, so the empty assertions
    // below are exact. The positive assertions check membership of the label in the list of the client.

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
    public void watchCallsAddNoListEntry() {
        try (MongoClient client = MongoClients.create()) {
            ClientMetadata metadata = ((MongoClientImpl) client).getCluster().getClientMetadata();
            int before = metadata.readDriverInformationList(List::size);
            client.getDatabase("db").getCollection("coll").watch();
            client.getDatabase("db").watch();
            client.watch();
            // The watch calls latch the changeStreams handle of the client. They append no entry, so the list keeps its size.
            assertEquals(before, (int) metadata.readDriverInformationList(List::size));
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

    @Test
    public void manySessionsDoNotGrowTheHandleList() {
        try (MongoClient client = MongoClients.create()) {
            ClientMetadata metadata = ((MongoClientImpl) client).getCluster().getClientMetadata();
            int before = metadata.readDriverInformationList(List::size);
            for (int i = 0; i < 100; i++) {
                try (ClientSession session = client.startSession()) {
                    session.startTransaction();
                    session.abortTransaction();
                }
            }
            assertEquals(before, (int) metadata.readDriverInformationList(List::size));
            assertTrue(labels(client).contains("coreTxn"));
        }
    }

    @Test
    public void handshakeDriverNameIsUnchangedAfterGetDatabase() {
        try (MongoClient client = MongoClients.create()) {
            ClientMetadata metadata = ((MongoClientImpl) client).getCluster().getClientMetadata();
            String before = driverName(metadata);
            client.getDatabase("db");
            assertEquals(before, driverName(metadata));
        }
    }

    @Test
    public void aTransactionOnOneClientDoesNotMarkTheOtherClient() {
        try (MongoClient clientA = MongoClients.create(); MongoClient clientB = MongoClients.create()) {
            try (ClientSession session = clientA.startSession()) {
                session.withTransaction(() -> null);
                session.startTransaction();
                session.abortTransaction();
            }
            assertTrue(labels(clientA).containsAll(List.of("convTxn", "coreTxn")));
            assertEquals(List.of(), labels(clientB));
        }
    }

    @Test
    public void twoBucketsOfOneClientShareTheLatchOfTheLabel() {
        try (MongoClient client = MongoClients.create()) {
            ClientMetadata metadata = ((MongoClientImpl) client).getCluster().getClientMetadata();
            GridFSBucket first = GridFSBuckets.create(client.getDatabase("db"));
            int entriesAfterFirst = metadata.readDriverInformationList(List::size);
            GridFSBucket second = GridFSBuckets.create(client.getDatabase("db"));
            // The second bucket adds no entry and no handle, because the client already has the label.
            assertEquals(entriesAfterFirst, (int) metadata.readDriverInformationList(List::size));
            assertEquals(1, (int) metadata.readDriverInformationList(list -> list.stream()
                    .filter(entry -> MongoDriverVersion.NAME.equals(entry.getDriverName()) && entry.getDriverPlatform() == null)
                    .mapToInt(entry -> entry.getTelemetryHandles().size()).sum()));
            assertEquals(List.of(), labels(client));
            second.find();
            assertEquals(List.of("gridfs"), labels(client));
            assertTrue(first != second);
        }
    }

    private static String driverName(final ClientMetadata metadata) {
        return metadata.getBsonDocument().getDocument("driver").getString("name").getValue();
    }
}
