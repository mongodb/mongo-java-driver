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

package com.mongodb.reactivestreams.client.internal;

import com.mongodb.MongoDriverInformation;
import com.mongodb.FeatureHandle;
import com.mongodb.reactivestreams.client.ClientSession;
import com.mongodb.reactivestreams.client.MongoClient;
import com.mongodb.reactivestreams.client.MongoClients;
import com.mongodb.internal.connection.ClientMetadata;
import com.mongodb.internal.telemetry.TelemetryCodecRegistry;
import com.mongodb.internal.telemetry.TelemetrySamplerDemoBackgroundJob;
import com.mongodb.internal.telemetry.TelemetryStore;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.reactivestreams.Subscriber;
import org.reactivestreams.Subscription;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static com.mongodb.client.model.Filters.eq;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The reactive parity of the framework label binding. The appendMetadata call binds the passed object to the store of this
 * client. A label that registers later on that object shows at the next sample. The bind is idempotent. A use before the bind still reports.
 */
public class ReactiveAppendMetadataBindingTest {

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
    public void appendMetadataCapturesTheFrameworkHandlesForThatClientOnly() {
        MongoDriverInformation driverInformation = MongoDriverInformation.builder().driverName("spring-data-mongodb").driverVersion("4.3.0").build();
        FeatureHandle handle = driverInformation.register("spring");
        clientA.appendMetadata(driverInformation);
        handle.used();
        assertEquals(List.of("spring"), labels(metadataOf(clientA)));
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
    public void aNestedBuilderLandsOnTheOwningReactiveClientStore() {
        // The raw root renders lazily. The size call unwraps it, so the nested builder renders.
        new Document("$and", List.of(eq("x", 1))).toBsonDocument(Document.class, clientA.getCodecRegistry()).size();
        assertEquals(1L, storeA.drain().get("queryBuilders"));
        assertTrue(storeB.drain().isEmpty());
    }

    @Test
    public void aDoubleAppendMetadataCaptureIsIdempotent() {
        MongoDriverInformation driverInformation = MongoDriverInformation.builder().driverName("spring-data-mongodb").driverVersion("4.3.0").build();
        driverInformation.register("spring");
        int boundAtConstruction = (int) metadataOf(clientA).readDriverInformationList(List::size);
        clientA.appendMetadata(driverInformation);
        clientA.appendMetadata(driverInformation);
        // The client captures its own info object at construction. The appended object adds exactly one entry.
        assertEquals(boundAtConstruction + 1,
                (int) metadataOf(clientA).readDriverInformationList(List::size));
    }

    @Test
    public void aReactiveSessionTransactionLatchesCoreTxnOnThatClientOnly() throws InterruptedException {
        ClientSession session = startSessionOf(clientA);
        session.startTransaction();
        assertTrue(labels(metadataOf(clientA)).contains("coreTxn"));
        assertTrue(labels(metadataOf(clientB)).isEmpty());
    }

    private static ClientSession startSessionOf(final MongoClient client) throws InterruptedException {
        AtomicReference<ClientSession> session = new AtomicReference<>();
        CountDownLatch done = new CountDownLatch(1);
        client.startSession().subscribe(new Subscriber<ClientSession>() {
            @Override
            public void onSubscribe(final Subscription subscription) {
                subscription.request(1);
            }

            @Override
            public void onNext(final ClientSession value) {
                session.set(value);
            }

            @Override
            public void onError(final Throwable t) {
                done.countDown();
            }

            @Override
            public void onComplete() {
                done.countDown();
            }
        });
        assertTrue(done.await(5, TimeUnit.SECONDS));
        assertNotNull(session.get());
        return session.get();
    }
}
