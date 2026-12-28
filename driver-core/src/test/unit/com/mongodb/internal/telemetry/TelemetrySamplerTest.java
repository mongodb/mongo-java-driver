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

package com.mongodb.internal.telemetry;

import com.mongodb.MongoDriverInformation;
import com.mongodb.internal.build.MongoDriverVersion;
import com.mongodb.internal.connection.ClientMetadata;
import com.mongodb.internal.connection.ConcreteMongoDriverInformation;
import org.bson.BsonDocument;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;

import static java.util.concurrent.TimeUnit.SECONDS;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class TelemetrySamplerTest {

    private TelemetryStore store;
    private ClientMetadata metadata;

    @BeforeEach
    public void clearStore() {
        TelemetryStore.NONE.drain();
        store = TelemetryStore.create();
        metadata = new ClientMetadata(null, MongoDriverInformation.builder().build());
    }

    @AfterEach
    public void restoreStore() {
        store.drain();
        TelemetryStore.NONE.drain();
    }

    @Test
    public void toJsonLineWritesTheDeltasInRegistryOrder() {
        Map<String, Long> deltas = new LinkedHashMap<>();
        deltas.put("queryBuilders", 12L);
        deltas.put("queryRaw", 8L);
        BsonDocument parsed = BsonDocument.parse(TelemetrySamplerDemoBackgroundJob.toJsonLine(2000, List.of(), deltas));
        assertEquals("java", parsed.getString("driver").getValue());
        assertEquals(2000, parsed.getNumber("intervalMs").longValue());
        assertTrue(parsed.getString("ts").getValue().endsWith("Z"));
        assertTrue(!parsed.containsKey("features"));
        BsonDocument apiUsage = parsed.getDocument("apiUsage");
        assertEquals(12, apiUsage.getNumber("queryBuilders").longValue());
        assertEquals(8, apiUsage.getNumber("queryRaw").longValue());
    }

    @Test
    public void theApiUsageObjectCarriesMqlBuilders() {
        Map<String, Long> deltas = new LinkedHashMap<>();
        deltas.put("queryBuilders", 24L);
        deltas.put("mqlBuilders", 8L);
        BsonDocument apiUsage = BsonDocument.parse(TelemetrySamplerDemoBackgroundJob.toJsonLine(2000, List.of(), deltas))
                .getDocument("apiUsage");
        assertEquals(24, apiUsage.getNumber("queryBuilders").longValue());
        assertEquals(8, apiUsage.getNumber("mqlBuilders").longValue());
    }

    @Test
    public void toJsonLineOmitsTheApiUsageDeltasAndKeepsTheFeatures() {
        BsonDocument parsed = BsonDocument.parse(TelemetrySamplerDemoBackgroundJob.toJsonLine(2000,
                List.of(new FeatureEntry("convTxn", "spring", "4.3.0"), new FeatureEntry("coreTxn", "spring", "4.3.0")), Map.of()));
        assertEquals(List.of("convTxn", "coreTxn"), labelsOf(parsed));
        assertTrue(parsed.getDocument("apiUsage").isEmpty());
    }

    @Test
    public void eachFeatureCarriesTheDriverNameAndVersionOfItsInfo() {
        ConcreteMongoDriverInformation framework = (ConcreteMongoDriverInformation) MongoDriverInformation.builder()
                .driverName("spring-data-mongodb").driverVersion("4.3.0").build();
        framework.register("spring.aggregation").used();
        ClientMetadata frameworkMetadata = new ClientMetadata(null, framework);
        BsonDocument parsed = BsonDocument.parse(TelemetrySamplerDemoBackgroundJob.toJsonLine(2000,
                TelemetrySamplerDemoBackgroundJob.latchedEntries(frameworkMetadata), Map.of()));
        BsonDocument feature = parsed.getArray("features").get(0).asDocument();
        assertEquals("spring.aggregation", feature.getString("label").getValue());
        assertEquals("spring-data-mongodb", feature.getString("driverName").getValue());
        assertEquals("4.3.0", feature.getString("driverVersion").getValue());
    }

    @Test
    public void theInternalComponentEntriesCarryTheJavaNameAndVersionDirectly() {
        ConcreteMongoDriverInformation internal = (ConcreteMongoDriverInformation) MongoDriverInformation.builder()
                .driverName(MongoDriverVersion.NAME).driverVersion(MongoDriverVersion.VERSION).build();
        internal.register("gridfs").used();
        ClientMetadata internalMetadata = new ClientMetadata(null, internal);
        BsonDocument parsed = BsonDocument.parse(TelemetrySamplerDemoBackgroundJob.toJsonLine(2000,
                TelemetrySamplerDemoBackgroundJob.latchedEntries(internalMetadata), Map.of()));
        BsonDocument feature = parsed.getArray("features").get(0).asDocument();
        assertEquals(MongoDriverVersion.NAME, feature.getString("driverName").getValue());
        assertEquals(MongoDriverVersion.VERSION, feature.getString("driverVersion").getValue());
    }

    private static List<String> labelsOf(final BsonDocument line) {
        return line.getArray("features").stream().map(v -> v.asDocument().getString("label").getValue()).toList();
    }

    @Test
    public void theSamplerWritesOneLinePerIntervalWithTheExactDelta() throws Exception {
        long intervalMs = 1000;
        ByteArrayOutputStream captured = new ByteArrayOutputStream();
        try (TelemetrySamplerDemoBackgroundJob sampler = new TelemetrySamplerDemoBackgroundJob(intervalMs, printStreamOf(captured), store, metadata)) {
            runWorkload();
            Thread.sleep(intervalMs * 2 + 500);
        }
        String[] lines = nonEmptyLines(captured);
        assertEquals(1, lines.length);
        BsonDocument parsed = BsonDocument.parse(lines[0]);
        assertEquals("java", parsed.getString("driver").getValue());
        // The line carries no client field.
        assertTrue(!parsed.containsKey("client"));
        BsonDocument apiUsage = parsed.getDocument("apiUsage");
        assertEquals(50, apiUsage.getNumber("queryBuilders").longValue());
        assertEquals(30, apiUsage.getNumber("queryRaw").longValue());
    }

    @Test
    public void theSamplerResendsTheLatchedLabelsInEveryLine() throws Exception {
        long intervalMs = 1000;
        ConcreteMongoDriverInformation info = (ConcreteMongoDriverInformation) MongoDriverInformation.builder()
                .driverName(MongoDriverVersion.NAME).driverVersion(MongoDriverVersion.VERSION).build();
        com.mongodb.FeatureHandle handle = info.register("convTxn");
        ClientMetadata infoMetadata = new ClientMetadata(null, info);
        handle.used();
        ByteArrayOutputStream captured = new ByteArrayOutputStream();
        try (TelemetrySamplerDemoBackgroundJob sampler = new TelemetrySamplerDemoBackgroundJob(intervalMs, printStreamOf(captured), store, infoMetadata)) {
            runWorkload();
            Thread.sleep(intervalMs * 3 + 500);
        }
        String[] lines = nonEmptyLines(captured);
        // The first line carries the workload delta and the label. The next lines carry no delta, only the resent label.
        assertEquals(3, lines.length);
        BsonDocument first = BsonDocument.parse(lines[0]);
        BsonDocument second = BsonDocument.parse(lines[1]);
        BsonDocument third = BsonDocument.parse(lines[2]);
        assertEquals(List.of("convTxn"), labelsOf(first));
        assertEquals(List.of("convTxn"), labelsOf(second));
        assertEquals(List.of("convTxn"), labelsOf(third));
        assertTrue(second.getDocument("apiUsage").isEmpty());
        assertTrue(third.getDocument("apiUsage").isEmpty());
    }

    @Test
    public void anEmptyIntervalWithNoLatchedLabelWritesNoLine() throws Exception {
        long intervalMs = 1000;
        ByteArrayOutputStream captured = new ByteArrayOutputStream();
        try (TelemetrySamplerDemoBackgroundJob sampler = new TelemetrySamplerDemoBackgroundJob(intervalMs, printStreamOf(captured), store, metadata)) {
            Thread.sleep(intervalMs * 2 + 500);
        }
        assertEquals(0, captured.toString(StandardCharsets.UTF_8).trim().length());
    }

    @Test
    public void oneSamplerWritesOneLinePerStore() {
        TelemetryStore other = TelemetryStore.create();
        ClientMetadata otherMetadata = new ClientMetadata(null, MongoDriverInformation.builder().build());
        store.increment(ApiCounter.QUERY_BUILDERS);
        other.increment(ApiCounter.QUERY_BUILDERS);
        ByteArrayOutputStream captured = new ByteArrayOutputStream();
        try (TelemetrySamplerDemoBackgroundJob sampler = new TelemetrySamplerDemoBackgroundJob(3600000, printStreamOf(captured), store, metadata)) {
            sampler.sampleOnce();
        }
        try (TelemetrySamplerDemoBackgroundJob sampler = new TelemetrySamplerDemoBackgroundJob(3600000, printStreamOf(captured), other, otherMetadata)) {
            sampler.sampleOnce();
        }
        String[] lines = nonEmptyLines(captured);
        assertEquals(2, lines.length);
        // Each line carries no client field. The demo labels its own output.
        assertTrue(!BsonDocument.parse(lines[0]).containsKey("client"));
        assertTrue(!BsonDocument.parse(lines[1]).containsKey("client"));
    }

    @Test
    public void theSamplerReadsTheLabelsOfTheCapturedInfoObjects() {
        ConcreteMongoDriverInformation framework = (ConcreteMongoDriverInformation) MongoDriverInformation.builder()
                .driverName("spring-data-mongodb").driverVersion("4.3.0").build();
        ClientMetadata frameworkMetadata = new ClientMetadata(null, framework);
        framework.register("spring.aggregation").used();
        store.increment(ApiCounter.QUERY_BUILDERS);
        ByteArrayOutputStream captured = new ByteArrayOutputStream();
        try (TelemetrySamplerDemoBackgroundJob sampler = new TelemetrySamplerDemoBackgroundJob(3600000, printStreamOf(captured), store, frameworkMetadata)) {
            sampler.sampleOnce();
        }
        BsonDocument parsed = BsonDocument.parse(nonEmptyLines(captured)[0]);
        assertEquals("spring.aggregation", parsed.getArray("features").get(0).asDocument().getString("label").getValue());
    }

    @Test
    public void thePrintHappensAfterTheLockRelease() throws Exception {
        // A writer holds the write lock of the metadata. The tick blocks on the read lock, so the output stays empty. The line
        // appears only after the writer releases the lock.
        java.lang.reflect.Field lockField = ClientMetadata.class.getDeclaredField("readWriteLock");
        lockField.setAccessible(true);
        java.util.concurrent.locks.ReentrantReadWriteLock lock =
                (java.util.concurrent.locks.ReentrantReadWriteLock) lockField.get(metadata);
        CountDownLatch writerHolds = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        Thread writer = new Thread(() -> {
            lock.writeLock().lock();
            writerHolds.countDown();
            try {
                release.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                lock.writeLock().unlock();
            }
        });
        writer.start();
        writerHolds.await();
        store.increment(ApiCounter.QUERY_BUILDERS);
        ByteArrayOutputStream captured = new ByteArrayOutputStream();
        long intervalMs = 100;
        try (TelemetrySamplerDemoBackgroundJob sampler = new TelemetrySamplerDemoBackgroundJob(intervalMs, printStreamOf(captured), store, metadata)) {
            Thread.sleep(intervalMs * 3);
            assertEquals(0, captured.size());
            release.countDown();
            Thread.sleep(intervalMs * 2);
        } finally {
            release.countDown();
            writer.join(SECONDS.toMillis(30));
        }
        assertEquals(1, nonEmptyLines(captured).length);
    }

    @Test
    public void closeStopsTheThread() throws Exception {
        long intervalMs = 100;
        ByteArrayOutputStream captured = new ByteArrayOutputStream();
        try (TelemetrySamplerDemoBackgroundJob ignored = new TelemetrySamplerDemoBackgroundJob(intervalMs, printStreamOf(captured), store, metadata)) {
            Thread.sleep(intervalMs * 2);
        }
        for (Thread thread : Thread.getAllStackTraces().keySet()) {
            assertTrue(!thread.getName().startsWith("mongodb-telemetry"), thread.getName());
        }
    }

    private static PrintStream printStreamOf(final ByteArrayOutputStream captured) {
        return new PrintStream(captured, true, StandardCharsets.UTF_8);
    }

    private static String[] nonEmptyLines(final ByteArrayOutputStream captured) {
        return List.of(captured.toString(StandardCharsets.UTF_8).split(System.lineSeparator()))
                .stream().filter(line -> !line.isBlank()).toArray(String[]::new);
    }

    private void runWorkload() {
        for (int i = 0; i < 50; i++) {
            store.increment(ApiCounter.QUERY_BUILDERS);
        }
        for (int i = 0; i < 30; i++) {
            store.increment(ApiCounter.QUERY_RAW);
        }
    }
}
