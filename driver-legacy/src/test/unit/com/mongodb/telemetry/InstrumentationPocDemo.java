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

package com.mongodb.telemetry;

import com.mongodb.DB;
import com.mongodb.DBCollection;
import com.mongodb.MongoClientURI;
import com.mongodb.MongoNamespace;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.InsertOneModel;
import com.mongodb.client.gridfs.GridFSBucket;
import com.mongodb.client.gridfs.GridFSBuckets;
import com.mongodb.client.model.bulk.ClientNamespacedWriteModel;
import com.mongodb.internal.telemetry.TelemetryStore;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.Document;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;

import static com.mongodb.BasicDBObjectBuilder.start;

/**
 * The demo of the instrumentation POC. The demo runs a workload loop. The sampler writes one JSON line per interval. The operator stops
 * the demo with Ctrl+C.
 * <p>
 * The demo sets the sample interval before the first instrumented call. The store reads the interval property once, at class
 * initialization.
 * <p>
 * The environment variable {@code MONGODB_TELEMETRY_POC_URI} overrides the target. The default target is
 * {@code mongodb://localhost:27017}. The kill switch {@code mongodb.telemetryPoc.enabled=false} turns off every counter. The demo then
 * prints no lines, and the operations still succeed.
 */
public final class InstrumentationPocDemo {

    private static final long INTERVAL_MS = 2000;
    private static final long ROUND_MS = 500;

    public static void main(final String[] notUsed) throws Exception {
        if (System.getProperty(TelemetryStore.INTERVAL_PROPERTY) == null) {
            System.setProperty(TelemetryStore.INTERVAL_PROPERTY, String.valueOf(INTERVAL_MS));
        }
        String uri = System.getenv().getOrDefault("MONGODB_TELEMETRY_POC_URI", "mongodb://localhost:27017");
        System.out.println("[instrumentation-poc] connected: " + uri + ", interval: "
                + System.getProperty(TelemetryStore.INTERVAL_PROPERTY) + "ms");
        System.out.println("[instrumentation-poc] workload: 3 builder, 2 raw, 1 bulk per " + ROUND_MS + "ms; "
                + "legacy every 4th round; client bulk every 8th round; "
                + "one convenient transaction per round; core transaction every 4th round; one GridFS upload per round");

        try (MongoClient client = MongoClients.create(uri);
             com.mongodb.MongoClient legacyClient = new com.mongodb.MongoClient(new MongoClientURI(uri))) {
            MongoCollection<Document> collection = client.getDatabase("telemetryPoc").getCollection("demo");
            DB legacyDatabase = legacyClient.getDB("telemetryPoc");
            // Bucket creation does not latch the gridfs label. The first upload does.
            GridFSBucket gridFsBucket = GridFSBuckets.create(client.getDatabase("telemetryPoc"));
            // The drain call starts the store and the sampler at a known time. It also clears startup residue.
            TelemetryStore.drain();
            long round = 0;
            // Offset the round grid by a quarter of the sample interval. The counter increments then stay far from the sample
            // boundaries, and each sample window holds exactly four rounds.
            long nextRoundAt = System.nanoTime() + INTERVAL_MS * 1_000_000L / 8;
            while (true) {
                round++;
                runRound(client, collection, legacyDatabase.getCollection("demo"), gridFsBucket, round);
                nextRoundAt += ROUND_MS * 1_000_000L;
                long sleepNanos = nextRoundAt - System.nanoTime();
                if (sleepNanos > 0) {
                    Thread.sleep(sleepNanos / 1_000_000L, (int) (sleepNanos % 1_000_000L));
                }
            }
        }
    }

    private static void runRound(final MongoClient client, final MongoCollection<Document> collection,
            final DBCollection legacyCollection, final GridFSBucket gridFsBucket, final long round) throws Exception {
        // 3 builder queries: queryBuilders +3 per round.
        for (int i = 0; i < 3; i++) {
            collection.find(Filters.eq("round", round)).first();
        }
        // 2 raw queries: queryRaw +2 per round.
        collection.find(new Document("round", round)).first();
        collection.find(new BsonDocument("round", new BsonInt32((int) round))).first();
        // 1 collection-level bulk write: bulkWriteCollection +1 per round.
        collection.bulkWrite(List.of(new InsertOneModel<>(new Document("op", "collectionBulk").append("round", round))));
        // 1 legacy bulk write every 4th round: bulkWriteLegacy +1 per fourth round.
        if (round % 4 == 0) {
            com.mongodb.BulkWriteOperation legacyBulk = legacyCollection.initializeOrderedBulkOperation();
            legacyBulk.insert(start().append("op", "legacyBulk").append("round", round).get());
            legacyBulk.execute();
        }
        // 1 client-level bulk write every 8th round: bulkWriteClient +1 per eighth round.
        if (round % 8 == 0) {
            client.bulkWrite(List.of(ClientNamespacedWriteModel.insertOne(
                    new MongoNamespace("telemetryPoc", "demo"),
                    new Document("op", "clientBulk").append("round", round))));
        }
        // 1 GridFS upload per round: the gridfs label latches on the first bucket operation, not on bucket creation.
        try (InputStream source = new ByteArrayInputStream("telemetry-poc-demo".getBytes(StandardCharsets.UTF_8))) {
            gridFsBucket.uploadFromStream("demo-" + round, source);
        }
        // 1 convenient transaction per round: the convTxn label latches on the first wrapper call.
        // The body carries no operation, so the demo needs no transaction-capable server.
        try (com.mongodb.client.ClientSession session = client.startSession()) {
            session.withTransaction(() -> null);
        }
        // 1 core transaction every 4th round, without the wrapper: the coreTxn label latches on
        // the first core startTransaction. The body carries no operation, so the commit sends
        // nothing.
        if (round % 4 == 0) {
            try (com.mongodb.client.ClientSession session = client.startSession()) {
                session.startTransaction();
                session.abortTransaction();
            }
        }
    }

    private InstrumentationPocDemo() {
    }
}
