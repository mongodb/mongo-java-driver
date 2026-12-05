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
import com.mongodb.internal.telemetry.TelemetryStore;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.Document;
import org.bson.UuidRepresentation;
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

public class MongoCollectionImplUsageCountersTest {

    private MongoCollectionImpl<Document> collection;

    @BeforeEach
    public void setUp() {
        TelemetryStore.drain();
        collection = newCollection(new TestOperationExecutor(new ArrayList<>(List.of())));
    }

    @AfterEach
    public void clearStore() {
        TelemetryStore.drain();
    }

    @Test
    public void findWithARawDocumentFilterCountsOneQueryRaw() {
        collection.find(new Document("x", 1));
        Map<String, Long> deltas = TelemetryStore.drain();
        assertEquals(1L, deltas.get("queryRaw"));
        assertFalse(deltas.containsKey("queryBuilders"));
    }

    @Test
    public void findWithARawBsonDocumentFilterCountsOneQueryRaw() {
        collection.find(new BsonDocument("x", new BsonInt32(1)));
        assertEquals(1L, TelemetryStore.drain().get("queryRaw"));
    }

    @Test
    public void findWithABuilderFilterCountsNothingAtTheCall() {
        collection.find(eq("x", 1));
        assertTrue(TelemetryStore.drain().isEmpty());
    }

    @Test
    public void anExecutedBuilderQueryCountsOncePerNode() {
        collection = newCollection(new TestOperationExecutor(new ArrayList<>(Collections.singletonList(emptyBatchCursor()))));
        assertNull(collection.find(and(eq("x", 1), lt("y", 3))).first());
        Map<String, Long> deltas = TelemetryStore.drain();
        assertEquals(2L, deltas.get("queryBuilders"));
        assertFalse(deltas.containsKey("queryRaw"));
    }

    @Test
    public void norOfRawDocumentsThroughFindCountsTwoQueryRawAndNoQueryBuilders() {
        collection = newCollection(new TestOperationExecutor(new ArrayList<>(Collections.singletonList(emptyBatchCursor()))));
        assertNull(collection.find(nor(new Document("a", 1), new BsonDocument("b", new BsonInt32(1)))).first());
        Map<String, Long> deltas = TelemetryStore.drain();
        assertEquals(2L, deltas.get("queryRaw"));
        assertFalse(deltas.containsKey("queryBuilders"));
    }

    @Test
    public void emptyAndWhereClassifyAsRawThroughTheEntryCheck() {
        collection.find(empty());
        collection.find(where("this.x == 1"));
        assertEquals(2L, TelemetryStore.drain().get("queryRaw"));
    }

    @Test
    public void aQueryExecutedTwiceCountsTwice() {
        collection = newCollection(new TestOperationExecutor(new ArrayList<>(List.of(1L, 1L))));
        collection.countDocuments(new Document("x", 1));
        collection.countDocuments(new Document("x", 1));
        assertEquals(2L, TelemetryStore.drain().get("queryRaw"));

        collection = newCollection(new TestOperationExecutor(new ArrayList<>(List.of(emptyBatchCursor(), emptyBatchCursor()))));
        collection.find(eq("x", 1)).first();
        collection.find(eq("x", 1)).first();
        assertEquals(2L, TelemetryStore.drain().get("queryBuilders"));
    }

    @Test
    public void findWithNoFilterCountsNothing() {
        collection.find();
        collection.find(Document.class);
        assertTrue(TelemetryStore.drain().isEmpty());
    }

    @Test
    public void countDocumentsWithARawFilterCountsOneQueryRaw() {
        collection = newCollection(new TestOperationExecutor(new ArrayList<>(List.of(1L))));
        assertEquals(1L, collection.countDocuments(new Document("x", 1)));
        assertEquals(1L, TelemetryStore.drain().get("queryRaw"));
    }

    @Test
    public void distinctWithARawFilterCountsOneQueryRaw() {
        collection.distinct("x", new Document("x", 1), Integer.class);
        assertEquals(1L, TelemetryStore.drain().get("queryRaw"));
    }

    @Test
    public void deleteManyWithARawFilterCountsOneQueryRaw() {
        collection = newCollection(new TestOperationExecutor(new ArrayList<>(List.of(BulkWriteResult.acknowledged(DELETE, 1, 0, List.of(), List.of())))));
        assertNotNull(collection.deleteMany(new Document("x", 1)));
        assertEquals(1L, TelemetryStore.drain().get("queryRaw"));
    }

    @Test
    public void deleteOneWithARawFilterCountsOneQueryRaw() {
        collection = newCollection(new TestOperationExecutor(new ArrayList<>(List.of(BulkWriteResult.acknowledged(DELETE, 1, 0, List.of(), List.of())))));
        assertNotNull(collection.deleteOne(new BsonDocument()));
        assertEquals(1L, TelemetryStore.drain().get("queryRaw"));
    }

    @Test
    public void findOneAndDeleteWithARawFilterCountsOneQueryRaw() {
        collection = newCollection(new TestOperationExecutor(new ArrayList<>(Collections.singletonList(null))));
        assertNull(collection.findOneAndDelete(new Document("x", 1)));
        assertEquals(1L, TelemetryStore.drain().get("queryRaw"));
    }

    @Test
    public void bulkWriteCountsOneBulkWriteCollection() {
        collection = newCollection(new TestOperationExecutor(new ArrayList<>(
                List.of(BulkWriteResult.acknowledged(1, 0, 0, null, List.of(), List.of())))));
        assertNotNull(collection.bulkWrite(List.of(new InsertOneModel<>(new Document("x", 1)))));
        Map<String, Long> deltas = TelemetryStore.drain();
        assertEquals(1L, deltas.get("bulkWriteCollection"));
        assertFalse(deltas.containsKey("queryRaw"));
    }

    @Test
    public void aDelegatingOverloadCountsOneUseOnly() {
        collection = newCollection(new TestOperationExecutor(new ArrayList<>(List.of(BulkWriteResult.acknowledged(DELETE, 1, 0, List.of(), List.of()), BulkWriteResult.acknowledged(DELETE, 1, 0, List.of(), List.of())))));
        collection.deleteMany(new Document("x", 1));
        collection.deleteMany(new BsonDocument("x", new BsonInt32(1)), new DeleteOptions());
        assertEquals(2L, TelemetryStore.drain().get("queryRaw"));
    }

    @SuppressWarnings("unchecked")
    private static BatchCursor<Document> emptyBatchCursor() {
        BatchCursor<Document> cursor = mock(BatchCursor.class);
        when(cursor.hasNext()).thenReturn(false);
        return cursor;
    }

    private static MongoCollectionImpl<Document> newCollection(final TestOperationExecutor executor) {
        return new MongoCollectionImpl<>(new MongoNamespace("db", "coll"), Document.class,
                MongoClientSettings.getDefaultCodecRegistry(), ReadPreference.secondary(), ACKNOWLEDGED,
                true, true, null, ReadConcern.MAJORITY, UuidRepresentation.JAVA_LEGACY, null, TIMEOUT_SETTINGS, executor);
    }
}
