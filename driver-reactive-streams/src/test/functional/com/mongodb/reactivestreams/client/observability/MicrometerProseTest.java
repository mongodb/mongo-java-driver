/*
 * Copyright 2008-present MongoDB, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.mongodb.reactivestreams.client.observability;

import com.mongodb.MongoClientSettings;
import com.mongodb.client.AbstractMicrometerProseTest;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.reactivestreams.client.MongoClients;
import com.mongodb.reactivestreams.client.MongoCollection;
import com.mongodb.reactivestreams.client.syncadapter.SyncMongoClient;
import com.mongodb.observability.micrometer.MongodbObservation;
import com.mongodb.observability.micrometer.MongodbObservationContext;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationHandler;
import io.micrometer.tracing.exporter.FinishedSpan;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static com.mongodb.ClusterFixture.getDefaultDatabaseName;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Reactive Streams driver implementation of the Micrometer prose tests.
 */
public class MicrometerProseTest extends AbstractMicrometerProseTest {
    @Override
    protected MongoClient createMongoClient(final MongoClientSettings settings) {
        return new SyncMongoClient(settings);
    }

    @Override
    protected void runInTransaction(final ClientSession session, final Runnable body) {
        // the reactive driver has no withTransaction, so start and commit the transaction explicitly
        session.startTransaction();
        body.run();
        session.commitTransaction();
    }

    /**
     * Verifies that the {@code getMore} spans of a cursor iterated through the Reactive Streams API join the application span
     * the cursor was created in. Reactor requests each batch after the first in {@code onNext}, on the network I/O thread that
     * delivered the previous batch, where no application span is current. The sync adapter requests each batch from the calling
     * thread instead, so the tests inherited from {@link AbstractMicrometerProseTest} do not cover this.
     *
     * <p>This test is not from the specification.</p>
     */
    @Test
    void testGetMoreSpansOfReactiveCursorJoinTheApplicationSpan() {
        try (com.mongodb.reactivestreams.client.MongoClient client = MongoClients.create(tracedSettings("otel-reactive-get-more"))) {
            MongoCollection<Document> collection = client.getDatabase(getDefaultDatabaseName()).getCollection("test");
            Mono.from(collection.drop()).block();
            Mono.from(collection.insertMany(IntStream.range(0, 7).mapToObj(i -> new Document("_id", i))
                    .collect(Collectors.toList()))).block();

            // seven documents with a batchSize of 2 send three getMores
            Observation.createNotStarted("application", getObservationRegistry())
                    .observe(() -> Flux.from(collection.find().batchSize(2)).collectList().block());

            List<FinishedSpan> spans = getFinishedSpans();
            FinishedSpan application = spans.stream().filter(s -> s.getName().equals("application")).findFirst()
                    .orElseThrow(() -> new AssertionError("no application span in " + spans));
            long getMoresUnderApplication = spans.stream()
                    .filter(s -> application.getSpanId().equals(s.getParentId())
                            && s.getName().equals("getMore " + getDefaultDatabaseName() + ".test"))
                    .count();
            assertEquals(3, getMoresUnderApplication, "three getMore operation spans expected under " + application + ", got " + spans);
        }
    }

    /**
     * Verifies that a cursor still delivers its documents when an application {@code ObservationHandler} throws while a
     * {@code getMore} operation span stops.
     *
     * <p>This test is not from the specification.</p>
     */
    @Test
    void testGetMoreResultIsDeliveredWhenEndingItsSpanThrows() {
        getObservationRegistry().observationConfig().observationHandler(new ObservationHandler<Observation.Context>() {
            @Override
            public boolean supportsContext(final Observation.Context context) {
                return context instanceof MongodbObservationContext;
            }

            @Override
            public void onStop(final Observation.Context context) {
                MongodbObservationContext mongodbContext = (MongodbObservationContext) context;
                if (mongodbContext.getObservationType() == MongodbObservation.MONGODB_OPERATION
                        && "getMore".equals(mongodbContext.getCommandName())) {
                    throw new IllegalStateException("application handler failed when the getMore span stopped");
                }
            }
        });
        try (com.mongodb.reactivestreams.client.MongoClient client = MongoClients.create(tracedSettings("otel-get-more-end-throws"))) {
            MongoCollection<Document> collection = client.getDatabase(getDefaultDatabaseName()).getCollection("test");
            Mono.from(collection.drop()).block();
            Mono.from(collection.insertMany(IntStream.range(0, 5).mapToObj(i -> new Document("_id", i))
                    .collect(Collectors.toList()))).block();

            // five documents with a batchSize of 2 send two getMores, each of whose spans fails to stop
            List<Document> documents = Flux.from(collection.find().batchSize(2)).collectList().block(Duration.ofSeconds(30));
            assertEquals(5, documents == null ? 0 : documents.size());
        }
    }
}
