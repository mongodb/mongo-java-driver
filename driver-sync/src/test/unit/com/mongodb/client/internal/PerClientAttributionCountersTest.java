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

import com.mongodb.MongoClientSettings;
import com.mongodb.MongoDriverInformation;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.mql.MqlValues;
import com.mongodb.internal.connection.ClientMetadata;
import com.mongodb.internal.telemetry.TelemetryCodecRegistry;
import com.mongodb.internal.telemetry.TelemetrySamplerDemoBackgroundJob;
import com.mongodb.internal.telemetry.TelemetryStore;
import org.bson.Document;
import org.bson.codecs.StringCodec;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import static com.mongodb.client.model.Filters.and;
import static com.mongodb.client.model.Filters.eq;
import static com.mongodb.client.model.Filters.lt;
import static org.bson.codecs.configuration.CodecRegistries.fromCodecs;
import static org.bson.codecs.configuration.CodecRegistries.fromRegistries;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The per-client attribution of the counters. Two clients carry two stores. A render through a client handle lands on the store of that
 * client. A render through a plain registry counts nothing. The withCodecRegistry rewrap keeps the store of the owning client.
 */
public class PerClientAttributionCountersTest {

    private MongoClient clientA;
    private MongoClient clientB;
    private TelemetryStore storeA;
    private TelemetryStore storeB;

    @BeforeEach
    public void setUp() {
        clientA = MongoClients.create();
        clientB = MongoClients.create();
        storeA = TelemetryCodecRegistry.storeOf(clientA.getCodecRegistry());
        storeB = TelemetryCodecRegistry.storeOf(clientB.getCodecRegistry());
    }

    private static ClientMetadata metadataOf(final MongoClient client) {
        return ((MongoClientImpl) client).getCluster().getClientMetadata();
    }

    private static List<String> labels(final ClientMetadata metadata) {
        return TelemetrySamplerDemoBackgroundJob.latchedLabels(metadata);
    }

    @AfterEach
    public void closeClients() {
        clientA.close();
        clientB.close();
    }

    @Test
    public void eachClientOwnsADistinctStore() {
        assertFalse(storeA == storeB);
        assertFalse(storeA == TelemetryStore.NONE);
        assertFalse(storeB == TelemetryStore.NONE);
    }

    @Test
    public void aRenderThroughAClientRegistryLandsOnThatClientsStore() {
        eq("x", 1).toBsonDocument(Document.class, clientA.getCodecRegistry());
        and(eq("x", 1), lt("y", 3)).toBsonDocument(Document.class, clientB.getCodecRegistry());
        assertEquals(1L, storeA.drain().get("queryBuilders"));
        assertEquals(3L, storeB.drain().get("queryBuilders"));
        assertTrue(TelemetryStore.NONE.drain().isEmpty());
    }

    @Test
    public void aRenderThroughADatabaseRegistryLandsOnTheOwningClientStore() {
        MongoDatabase database = clientA.getDatabase("db");
        eq("x", 1).toBsonDocument(Document.class, database.getCodecRegistry());
        assertEquals(1L, storeA.drain().get("queryBuilders"));
        assertTrue(storeB.drain().isEmpty());
    }

    @Test
    public void aCrossClientRegistryReuseKeepsTheOuterWrapper() {
        // Client B rewraps the registry of client A. The outer wrapper of B wins. The count lands on B.
        MongoDatabase databaseOfBWithRegistryOfA = clientB.getDatabase("db").withCodecRegistry(clientA.getCodecRegistry());
        eq("x", 1).toBsonDocument(Document.class, databaseOfBWithRegistryOfA.getCodecRegistry());
        assertEquals(1L, storeB.drain().get("queryBuilders"));
        assertTrue(storeA.drain().isEmpty());
    }

    @Test
    public void aCollectionLevelRegistryRewrapKeepsTheOwningClientStore() {
        MongoDatabase database = clientA.getDatabase("db").withCodecRegistry(MongoClientSettings.getDefaultCodecRegistry());
        eq("x", 1).toBsonDocument(Document.class, database.getCodecRegistry());
        assertEquals(1L, storeA.drain().get("queryBuilders"));
    }

    @Test
    public void aNestedBuilderLandsOnTheRenderingClientOnly() {
        // The raw root renders lazily. The size call unwraps it, so the nested builders render.
        new Document("$and", List.of(eq("x", 1))).toBsonDocument(Document.class, clientA.getCodecRegistry()).size();
        new Document("$or", List.of(eq("y", 1), eq("z", 1))).toBsonDocument(Document.class, clientB.getCodecRegistry()).size();
        assertEquals(1L, storeA.drain().get("queryBuilders"));
        assertEquals(2L, storeB.drain().get("queryBuilders"));

        new Document("$and", List.of(eq("x", 1), eq("y", 1))).toBsonDocument(Document.class, clientA.getCodecRegistry()).size();
        new Document("$or", List.of(eq("z", 1))).toBsonDocument(Document.class, clientB.getCodecRegistry()).size();
        assertEquals(2L, storeA.drain().get("queryBuilders"));
        assertEquals(1L, storeB.drain().get("queryBuilders"));
    }

    @Test
    public void aCrossClientRegistryReuseKeepsTheOuterClientOnTheNestedPath() {
        MongoDatabase databaseOfBWithRegistryOfA = clientB.getDatabase("db").withCodecRegistry(clientA.getCodecRegistry());
        new Document("$and", List.of(eq("x", 1))).toBsonDocument(Document.class, databaseOfBWithRegistryOfA.getCodecRegistry()).size();
        assertEquals(1L, storeB.drain().get("queryBuilders"));
        assertTrue(storeA.drain().isEmpty());
    }

    @Test
    public void aCollectionLevelRewrapKeepsTheOwningStoreOnTheNestedPath() {
        MongoCollection<Document> collection = clientA.getDatabase("db").getCollection("coll")
                .withCodecRegistry(fromRegistries(fromCodecs(new StringCodec()), MongoClientSettings.getDefaultCodecRegistry()));
        new Document("$and", List.of(eq("x", 1))).toBsonDocument(Document.class, collection.getCodecRegistry()).size();
        assertEquals(1L, storeA.drain().get("queryBuilders"));
        assertTrue(storeB.drain().isEmpty());
    }

    @Test
    public void mqlLandsOnTheRenderingClientOnly() {
        Filters.expr(MqlValues.current().getInteger("a").gte(MqlValues.of(5))).toBsonDocument(Document.class, clientA.getCodecRegistry());
        Filters.expr(MqlValues.current().getInteger("a").add(MqlValues.of(1)).gte(MqlValues.of(5)))
                .toBsonDocument(Document.class, clientB.getCodecRegistry());
        assertEquals(3L, storeA.drain().get("mqlBuilders"));
        assertEquals(4L, storeB.drain().get("mqlBuilders"));

        Filters.expr(MqlValues.current().getInteger("a").add(MqlValues.of(1)).gte(MqlValues.of(5)))
                .toBsonDocument(Document.class, clientA.getCodecRegistry());
        Filters.expr(MqlValues.current().getInteger("a").gte(MqlValues.of(5))).toBsonDocument(Document.class, clientB.getCodecRegistry());
        assertEquals(4L, storeA.drain().get("mqlBuilders"));
        assertEquals(3L, storeB.drain().get("mqlBuilders"));
    }

    @Test
    public void mqlThroughACrossClientRegistryReuseLandsOnTheOuterClient() {
        MongoDatabase databaseOfBWithRegistryOfA = clientB.getDatabase("db").withCodecRegistry(clientA.getCodecRegistry());
        Filters.expr(MqlValues.current().getInteger("a").gte(MqlValues.of(5)))
                .toBsonDocument(Document.class, databaseOfBWithRegistryOfA.getCodecRegistry());
        assertEquals(3L, storeB.drain().get("mqlBuilders"));
        assertTrue(storeA.drain().isEmpty());
    }

    @Test
    public void aNestedRenderThroughTheDefaultRegistryCountsNothing() {
        new Document("$and", List.of(eq("x", 1))).toBsonDocument(Document.class, MongoClientSettings.getDefaultCodecRegistry()).size();
        assertTrue(storeA.drain().isEmpty());
        assertTrue(storeB.drain().isEmpty());
    }

    @Test
    public void aRenderThroughTheDefaultRegistryCountsNothing() {
        eq("x", 1).toBsonDocument(Document.class, MongoClientSettings.getDefaultCodecRegistry());
        assertTrue(storeA.drain().isEmpty());
        assertTrue(storeB.drain().isEmpty());
    }

    @Test
    public void aLabelLatchesOnTheOwningClientStoreOnly() {
        FeatureHandleHolder holder = new FeatureHandleHolder();
        MongoClientSettings settings = MongoClientSettings.builder().build();
        try (MongoClient client = MongoClients.create(settings, holder.driverInformation)) {
            TelemetryStore ownedStore = TelemetryCodecRegistry.storeOf(client.getCodecRegistry());
            holder.handle.used();
            assertEquals(List.of("spring"), labels(metadataOf(client)));
            assertTrue(labels(metadataOf(clientA)).isEmpty());
            assertTrue(labels(metadataOf(clientB)).isEmpty());
        }
    }

    @Test
    public void aLabelRegisteredAfterClientCreationDoesNotBind() {
        MongoClientSettings settings = MongoClientSettings.builder().build();
        try (MongoClient client = MongoClients.create(settings, MongoDriverInformation.builder().driverName("late-framework").driverVersion("1.0").build())) {
            MongoDriverInformation.builder().driverName("late-framework").driverVersion("1.0").build().register("late").used();
            // The label registers on a different object. The metadata of the client captured no such object.
            assertTrue(labels(metadataOf(client)).isEmpty());
        }
    }

    @Test
    public void clientCloseTouchesNoTelemetryThread() {
        // The client close touches no telemetry thread. The demo sampler is the only thread owner.
        Set<Thread> before = Thread.getAllStackTraces().keySet()
                .stream().filter(t -> t.getName().startsWith("mongodb-telemetry")).collect(Collectors.toSet());
        assertTrue(before.isEmpty());
        clientA.close();
        Set<Thread> after = Thread.getAllStackTraces().keySet()
                .stream().filter(t -> t.getName().startsWith("mongodb-telemetry")).collect(Collectors.toSet());
        assertTrue(after.isEmpty());
    }

    @Test
    public void appendMetadataBindsTheFrameworkHandlesToThatClientOnly() {
        FeatureHandleHolder holder = new FeatureHandleHolder();
        clientA.appendMetadata(holder.driverInformation);
        holder.handle.used();
        assertEquals(List.of("spring"), labels(metadataOf(clientA)));
        assertTrue(labels(metadataOf(clientB)).isEmpty());
    }

    @Test
    public void aUsedCallBeforeAppendMetadataStillReportsAfterTheAppend() {
        FeatureHandleHolder holder = new FeatureHandleHolder();
        holder.handle.used();
        clientA.appendMetadata(holder.driverInformation);
        assertEquals(List.of("spring"), labels(metadataOf(clientA)));
        assertTrue(labels(metadataOf(clientB)).isEmpty());
    }

    @Test
    public void aDoubleAppendMetadataBindIsIdempotent() {
        FeatureHandleHolder holder = new FeatureHandleHolder();
        int boundAtConstruction = (int) metadataOf(clientA).readDriverInformationList(List::size);
        clientA.appendMetadata(holder.driverInformation);
        clientA.appendMetadata(holder.driverInformation);
        holder.handle.used();
        assertEquals(List.of("spring"), labels(metadataOf(clientA)));
        // The client captures its own info object at construction. The appended object adds exactly one entry.
        int sourcesAtConstruction = (int) metadataOf(clientA).readDriverInformationList(List::size);
        assertEquals(boundAtConstruction + 1, sourcesAtConstruction);
        assertTrue(labels(metadataOf(clientB)).isEmpty());
    }

    @Test
    public void aLabelRegisteredAfterAppendMetadataShowsOnThatClientWithoutASecondAppendMetadata() {
        MongoDriverInformation driverInformation = MongoDriverInformation.builder().driverName("spring-data-mongodb")
                .driverVersion("4.3.0").build();
        clientA.appendMetadata(driverInformation);
        driverInformation.register("late").used();
        assertEquals(List.of("late"), labels(metadataOf(clientA)));
        assertTrue(labels(metadataOf(clientB)).isEmpty());
    }

    @Test
    public void anAppendMetadataObjectWithNoHandlesBindsNothing() {
        clientA.appendMetadata(MongoDriverInformation.builder().build());
        assertTrue(labels(metadataOf(clientA)).isEmpty());
    }

    @Test
    public void anAppendMetadataOnAClosedClientIsSafe() {
        FeatureHandleHolder holder = new FeatureHandleHolder();
        TelemetryStore store = TelemetryCodecRegistry.storeOf(clientA.getCodecRegistry());
        clientA.close();
        // The late bind reaches the store of the closed client. The latch records the use. No demo sampler drains it, so it
        // emits nothing.
        clientA.appendMetadata(holder.driverInformation);
        holder.handle.used();
        // The append still captures the object. The latch records the use. No demo sampler drains the store, so it emits nothing.
        assertEquals(List.of("spring"), labels(metadataOf(clientA)));
    }

    private static final class FeatureHandleHolder {
        final com.mongodb.FeatureHandle handle;
        final MongoDriverInformation driverInformation;

        FeatureHandleHolder() {
            // The object carries a driver name. An unnamed object is driver-internal and reports on every client.
            driverInformation = MongoDriverInformation.builder().driverName("spring-data-mongodb").driverVersion("4.3.0").build();
            handle = driverInformation.register("spring");
        }
    }
}
