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
import com.mongodb.MongoNamespace;
import com.mongodb.ReadConcern;
import com.mongodb.ReadPreference;
import com.mongodb.bulk.BulkWriteResult;
import com.mongodb.client.model.DeleteOptions;
import com.mongodb.client.model.InsertOneModel;
import com.mongodb.internal.operation.BatchCursor;
import com.mongodb.internal.telemetry.TelemetryCodecRegistry;
import com.mongodb.internal.telemetry.TelemetryStore;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.Document;
import org.bson.UuidRepresentation;
import org.bson.codecs.configuration.CodecRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static com.mongodb.ClusterFixture.TIMEOUT_SETTINGS;
import static com.mongodb.WriteConcern.ACKNOWLEDGED;
import static com.mongodb.client.model.Filters.and;
import static com.mongodb.client.model.Filters.empty;
import static com.mongodb.client.model.Filters.eq;
import static com.mongodb.client.model.Filters.lt;
import static com.mongodb.client.model.Filters.nor;
import static com.mongodb.client.model.Filters.where;
import static com.mongodb.internal.bulk.WriteRequest.Type.DELETE;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * The counters of the query execution paths. A raw root never enters a Filters class, so it counts nothing. The known consequence: a
 * plain raw filter gives no count. A builder-wrapped raw tree counts at the render, once per node.
 */
public class MongoCollectionImplUsageCountersTest {

    private TelemetryStore store;
    private CodecRegistry attributedCodecRegistry;
    private MongoCollectionImpl<Document> collection;

    @BeforeEach
    public void setUp() {
        store = TelemetryStore.create();
        attributedCodecRegistry = TelemetryCodecRegistry.forClient(MongoClientSettings.getDefaultCodecRegistry(),
                UuidRepresentation.JAVA_LEGACY, store);
        collection = newCollection(new TestOperationExecutor(new ArrayList<>(List.of())));
    }

    @AfterEach
    public void clearStore() {
        store.drain();
        TelemetryStore.NONE.drain();
    }

    @Test
    public void findWithARawRootCountsNothing() {
        collection.find(new Document("x", 1));
        collection.find(new BsonDocument("x", new BsonInt32(1)));
        assertTrue(store.drain().isEmpty());
    }

    @Test
    public void whereAndEmptyCountAsQueryBuildersOnExecution() {
        collection = newCollection(new TestOperationExecutor(new ArrayList<>(List.of(emptyBatchCursor(), emptyBatchCursor()))));
        assertNull(collection.find(where("this.x == 1")).first());
        assertNull(collection.find(empty()).first());
        Map<String, Long> deltas = store.drain();
        assertEquals(2L, deltas.get("queryBuilders"));
        assertFalse(deltas.containsKey("queryRaw"));
    }

    @Test
    public void findWithABuilderFilterCountsNothingAtTheCall() {
        collection.find(eq("x", 1));
        assertTrue(store.drain().isEmpty());
    }

    @Test
    public void anExecutedBuilderQueryCountsOncePerNode() {
        collection = newCollection(new TestOperationExecutor(new ArrayList<>(Collections.singletonList(emptyBatchCursor()))));
        assertNull(collection.find(and(eq("x", 1), lt("y", 3))).first());
        Map<String, Long> deltas = store.drain();
        assertEquals(3L, deltas.get("queryBuilders"));
        assertFalse(deltas.containsKey("queryRaw"));
    }

    @Test
    public void norOfRawDocumentsThroughFindCountsTwoQueryRawAndOneQueryBuilders() {
        collection = newCollection(new TestOperationExecutor(new ArrayList<>(Collections.singletonList(emptyBatchCursor()))));
        assertNull(collection.find(nor(new Document("a", 1), new BsonDocument("b", new BsonInt32(1)))).first());
        Map<String, Long> deltas = store.drain();
        assertEquals(2L, deltas.get("queryRaw"));
        assertEquals(1L, deltas.get("queryBuilders"));
    }

    @Test
    public void distinctWithABuilderWrappedRawTreeCountsOnExecution() {
        collection = newCollection(new TestOperationExecutor(new ArrayList<>(Collections.singletonList(emptyBatchCursor()))));
        assertNull(collection.distinct("x", nor(new Document("a", 1), new Document("b", 2)), Integer.class).first());
        Map<String, Long> deltas = store.drain();
        assertEquals(2L, deltas.get("queryRaw"));
        assertEquals(1L, deltas.get("queryBuilders"));
    }

    @Test
    public void aQueryExecutedTwiceCountsTwice() {
        collection = newCollection(new TestOperationExecutor(new ArrayList<>(List.of(emptyBatchCursor(), emptyBatchCursor()))));
        collection.find(eq("x", 1)).first();
        collection.find(eq("x", 1)).first();
        assertEquals(2L, store.drain().get("queryBuilders"));

        collection = newCollection(new TestOperationExecutor(new ArrayList<>(List.of(1L, 1L))));
        collection.countDocuments(nor(new Document("a", 1), new Document("b", 2)));
        collection.countDocuments(nor(new Document("a", 1), new Document("b", 2)));
        Map<String, Long> deltas = store.drain();
        assertEquals(4L, deltas.get("queryRaw"));
        assertEquals(2L, deltas.get("queryBuilders"));
    }

    @Test
    public void findWithNoFilterCountsNothing() {
        collection.find();
        collection.find(Document.class);
        assertTrue(store.drain().isEmpty());
    }

    @Test
    public void countDocumentsWithARawRootCountsNothing() {
        collection = newCollection(new TestOperationExecutor(new ArrayList<>(List.of(1L))));
        assertEquals(1L, collection.countDocuments(new Document("x", 1)));
        assertTrue(store.drain().isEmpty());
    }

    @Test
    public void deleteManyWithABuilderWrappedRawTreeCountsOnExecution() {
        collection = newCollection(new TestOperationExecutor(new ArrayList<>(List.of(BulkWriteResult.acknowledged(DELETE, 1, 0, List.of(), List.of())))));
        assertNotNull(collection.deleteMany(nor(new Document("a", 1), new Document("b", 2))));
        Map<String, Long> deltas = store.drain();
        assertEquals(2L, deltas.get("queryRaw"));
        assertEquals(1L, deltas.get("queryBuilders"));
    }

    @Test
    public void deleteOneWithARawRootCountsNothing() {
        collection = newCollection(new TestOperationExecutor(new ArrayList<>(List.of(BulkWriteResult.acknowledged(DELETE, 1, 0, List.of(), List.of())))));
        assertNotNull(collection.deleteOne(new BsonDocument()));
        assertTrue(store.drain().isEmpty());
    }

    @Test
    public void findOneAndDeleteWithARawRootCountsNothing() {
        collection = newCollection(new TestOperationExecutor(new ArrayList<>(Collections.singletonList(null))));
        assertNull(collection.findOneAndDelete(new Document("x", 1)));
        assertTrue(store.drain().isEmpty());
    }

    @Test
    public void bulkWriteCountsOneBulkWriteCollection() {
        collection = newCollection(new TestOperationExecutor(new ArrayList<>(
                List.of(BulkWriteResult.acknowledged(1, 0, 0, null, List.of(), List.of())))));
        assertNotNull(collection.bulkWrite(List.of(new InsertOneModel<>(new Document("x", 1)))));
        Map<String, Long> deltas = store.drain();
        assertEquals(1L, deltas.get("bulkWriteCollection"));
        assertFalse(deltas.containsKey("queryRaw"));
    }

    @Test
    public void aDelegatingOverloadCountsOneUseOnly() {
        collection = newCollection(new TestOperationExecutor(new ArrayList<>(List.of(BulkWriteResult.acknowledged(DELETE, 1, 0, List.of(), List.of()), BulkWriteResult.acknowledged(DELETE, 1, 0, List.of(), List.of())))));
        collection.deleteMany(nor(new Document("a", 1), new Document("b", 2)));
        collection.deleteMany(nor(new BsonDocument("a", new BsonInt32(1)), new BsonDocument("b", new BsonInt32(2))), new DeleteOptions());
        Map<String, Long> deltas = store.drain();
        assertEquals(4L, deltas.get("queryRaw"));
        assertEquals(2L, deltas.get("queryBuilders"));
    }

    @SuppressWarnings("unchecked")
    private static BatchCursor<Document> emptyBatchCursor() {
        BatchCursor<Document> cursor = mock(BatchCursor.class);
        when(cursor.hasNext()).thenReturn(false);
        return cursor;
    }

    private MongoCollectionImpl<Document> newCollection(final TestOperationExecutor executor) {
        return new MongoCollectionImpl<>(new MongoNamespace("db", "coll"), Document.class,
                attributedCodecRegistry, ReadPreference.secondary(), ACKNOWLEDGED,
                true, true, null, ReadConcern.MAJORITY, UuidRepresentation.JAVA_LEGACY, null, TIMEOUT_SETTINGS, executor);
    }
}
