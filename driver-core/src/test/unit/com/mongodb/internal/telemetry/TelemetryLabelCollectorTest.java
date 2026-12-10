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

import com.mongodb.FeatureHandle;
import com.mongodb.MongoDriverInformation;
import com.mongodb.internal.build.MongoDriverVersion;
import com.mongodb.internal.connection.ClientMetadata;
import com.mongodb.internal.connection.ConcreteMongoDriverInformation;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The feature-label collector of the demo sampler. The public registration path is MongoDriverInformation.register, which records the
 * handle on the owning info object. The sampler collects the latched entries of the objects that a client metadata captured. There is
 * no internal label enum, no separate latch array, and no process-wide registry.
 */
public class TelemetryLabelCollectorTest {

    @Test
    public void thePublicRegisterPathReturnsAWorkingHandle() {
        ConcreteMongoDriverInformation info = unnamedInfo();
        FeatureHandle handle = info.register("spring");
        assertEquals(List.of(), TelemetrySamplerDemoBackgroundJob.latchedLabels(metadataOf(info)));
        handle.used();
        assertEquals(List.of("spring"), TelemetrySamplerDemoBackgroundJob.latchedLabels(metadataOf(info)));
    }

    private static ConcreteMongoDriverInformation unnamedInfo() {
        // The info object carries no driver name. The sampler reads the name and the version from the entry, so a test that emits
        // through an unnamed entry uses the java name.
        return (ConcreteMongoDriverInformation) MongoDriverInformation.builder()
                .driverName(MongoDriverVersion.NAME).driverVersion(MongoDriverVersion.VERSION).build();
    }

    @Test
    public void aHandleLatchesOnceAndStaysLatched() {
        ConcreteMongoDriverInformation info = unnamedInfo();
        FeatureHandle handle = info.register("spring");
        handle.used();
        handle.used();
        handle.used();
        assertEquals(List.of("spring"), TelemetrySamplerDemoBackgroundJob.latchedLabels(metadataOf(info)));
        assertEquals(List.of("spring"), TelemetrySamplerDemoBackgroundJob.latchedLabels(metadataOf(info)));
    }

    @Test
    public void twoHandlesWithTheSameLabelDedupInTheEmitList() {
        ConcreteMongoDriverInformation first = unnamedInfo();
        ConcreteMongoDriverInformation second = unnamedInfo();
        first.register("spring").used();
        second.register("spring").used();
        assertEquals(List.of(new FeatureEntry("spring", MongoDriverVersion.NAME, MongoDriverVersion.VERSION)),
                List.copyOf(TelemetrySamplerDemoBackgroundJob.latchedEntries(metadataOf(first, second))));
    }

    @Test
    public void theEmitListIsSortedAndDeduped() {
        ConcreteMongoDriverInformation info = unnamedInfo();
        info.register("zeta").used();
        info.register("alpha").used();
        info.register("alpha").used();
        assertEquals(List.of("alpha", "zeta"), TelemetrySamplerDemoBackgroundJob.latchedLabels(metadataOf(info)));
    }

    @Test
    public void twoRegisterCallsOnOneInfoRecordTwoHandles() {
        ConcreteMongoDriverInformation info = namedInfo("spring", "4.3.0");
        info.register("a");
        info.register("b");
        assertEquals(2, handleCountOf(info));
    }

    @Test
    public void twoInfosWithOneLabelAndTwoVersionsGiveOneEntryOfTheFirstInfo() {
        // One client keeps one handle per label. The handle of the second info is skipped and shares the latch of the first.
        ConcreteMongoDriverInformation newer = namedInfo("spring", "4.3.0");
        ConcreteMongoDriverInformation older = namedInfo("spring", "4.2.1");
        newer.register("agg").used();
        older.register("agg").used();
        assertEquals(List.of(new FeatureEntry("agg", "spring", "4.3.0")),
                List.copyOf(TelemetrySamplerDemoBackgroundJob.latchedEntries(metadataOf(newer, older))));
    }

    @Test
    public void twoInfosWithOneLabelOneNameAndOneVersionGiveOneEntry() {
        ConcreteMongoDriverInformation first = namedInfo("spring", "4.3.0");
        ConcreteMongoDriverInformation second = namedInfo("spring", "4.3.0");
        first.register("agg").used();
        second.register("agg").used();
        assertEquals(List.of(new FeatureEntry("agg", "spring", "4.3.0")),
                List.copyOf(TelemetrySamplerDemoBackgroundJob.latchedEntries(metadataOf(first, second))));
    }

    @Test
    public void resetLatchUnlatchesAHandleThatTheTestOwns() {
        ConcreteMongoDriverInformation info = namedInfo("spring", "4.3.0");
        FeatureHandle handle = info.register("agg");
        handle.used();
        ClientMetadata metadata = new ClientMetadata(null, info);
        assertEquals(1, TelemetrySamplerDemoBackgroundJob.latchedEntries(metadata).size());
        // The tests track their own handles. There is no production reset hook.
        for (FeatureHandle owned : handlesOf(info)) {
            ((DriverFeatureHandle) owned).resetLatch();
        }
        assertEquals(0, TelemetrySamplerDemoBackgroundJob.latchedEntries(metadata).size());
    }

    @Test
    public void aUsedHandleNeverThrows() {
        ConcreteMongoDriverInformation info = unnamedInfo();
        FeatureHandle handle = info.register("spring");
        for (int i = 0; i < 1000; i++) {
            handle.used();
        }
        assertEquals(List.of("spring"), TelemetrySamplerDemoBackgroundJob.latchedLabels(metadataOf(info)));
    }

    @Test
    public void sixteenThreadsOnOneHandleLatchItOnce() throws Exception {
        int threads = 16;
        ConcreteMongoDriverInformation info = unnamedInfo();
        FeatureHandle handle = info.register("spring");
        CountDownLatch startGate = new CountDownLatch(1);
        ExecutorService executor = Executors.newFixedThreadPool(threads);
        try {
            for (int i = 0; i < threads; i++) {
                executor.submit(() -> {
                    startGate.await();
                    handle.used();
                    return null;
                });
            }
            startGate.countDown();
            executor.shutdown();
            org.junit.jupiter.api.Assertions.assertTrue(executor.awaitTermination(30, SECONDS));
        } finally {
            executor.shutdownNow();
        }
        assertEquals(List.of("spring"), TelemetrySamplerDemoBackgroundJob.latchedLabels(metadataOf(info)));
    }

    @Test
    public void constructionCapturesTheInfoObjectAndItsLaterLabelsShow() {
        ConcreteMongoDriverInformation info = namedInfo("spring", "4.3.0");
        ClientMetadata metadata = new ClientMetadata(null, info);
        assertTrue(TelemetrySamplerDemoBackgroundJob.latchedEntries(metadata).isEmpty());
        info.register("late").used();
        assertEquals(List.of(new FeatureEntry("late", "spring", "4.3.0")),
                List.copyOf(TelemetrySamplerDemoBackgroundJob.latchedEntries(metadata)));
    }

    @Test
    public void appendTwiceWithOneObjectCapturesItOnce() {
        ConcreteMongoDriverInformation info = namedInfo("spring", "4.3.0");
        ClientMetadata metadata = new ClientMetadata(null, info);
        metadata.append(info);
        metadata.append(info);
        assertEquals(2, (int) metadata.readDriverInformationList(List::size));
    }

    @Test
    public void appendWithADistinctButEqualValueObjectMergesTheHandles() {
        ConcreteMongoDriverInformation first = namedInfo("spring", "4.3.0");
        ConcreteMongoDriverInformation second = namedInfo("spring", "4.3.0");
        ClientMetadata metadata = new ClientMetadata(null, first);
        second.register("agg").used();
        metadata.append(second);
        // The value semantics stay: one entry per value. The handles of the distinct but equal-value entry merge onto the kept entry.
        assertEquals(2, (int) metadata.readDriverInformationList(List::size));
        assertEquals(List.of(new FeatureEntry("agg", "spring", "4.3.0")),
                List.copyOf(TelemetrySamplerDemoBackgroundJob.latchedEntries(metadata)));
    }

    @Test
    public void twoMetadataObjectsDoNotSeeEachOthersLabels() {
        ConcreteMongoDriverInformation infoA = namedInfo("spring", "4.3.0");
        ConcreteMongoDriverInformation infoB = namedInfo("other", "1.0");
        ClientMetadata metadataA = new ClientMetadata(null, infoA);
        ClientMetadata metadataB = new ClientMetadata(null, infoB);
        infoA.register("spring.aggregation").used();
        assertEquals(List.of(new FeatureEntry("spring.aggregation", "spring", "4.3.0")),
                List.copyOf(TelemetrySamplerDemoBackgroundJob.latchedEntries(metadataA)));
        assertTrue(TelemetrySamplerDemoBackgroundJob.latchedEntries(metadataB).isEmpty());
    }

    @Test
    public void aBuilderCopySeesAHandleRegisteredOnTheSourceAfterBuild() {
        ConcreteMongoDriverInformation source = namedInfo("spring", "4.3.0");
        ConcreteMongoDriverInformation copy = (ConcreteMongoDriverInformation) MongoDriverInformation.builder(source)
                .driverName("spring-boot").driverVersion("3.5.0").build();
        ClientMetadata metadata = new ClientMetadata(null, copy);
        source.register("late").used();
        // The copy keeps the entry references of the source. A handle that registers on the source after build() rides the shared
        // entry, so the copy reports it too. The old builder-copy limitation is gone.
        assertEquals(List.of(new FeatureEntry("late", "spring", "4.3.0")),
                List.copyOf(TelemetrySamplerDemoBackgroundJob.latchedEntries(metadata)));
    }

    @Test
    public void theVisitorWaitsWhileAWriterHoldsTheWriteLock() throws Exception {
        ClientMetadata metadata = new ClientMetadata(null, namedInfo("spring", "4.3.0"));
        java.lang.reflect.Field lockField = ClientMetadata.class.getDeclaredField("readWriteLock");
        lockField.setAccessible(true);
        ReentrantReadWriteLock lock = (ReentrantReadWriteLock) lockField.get(metadata);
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
        // The reader runs under the read lock. It waits while the writer holds the write lock, and it finishes after the release.
        CountDownLatch readerDone = new CountDownLatch(1);
        Thread reader = new Thread(() -> {
            metadata.readDriverInformationList(list -> list.size());
            readerDone.countDown();
        });
        reader.start();
        // The reader has not finished while the writer holds the write lock.
        assertFalse(readerDone.await(10, SECONDS));
        release.countDown();
        reader.join(SECONDS.toMillis(30));
        writer.join(SECONDS.toMillis(30));
        assertEquals(0, readerDone.getCount());
    }

    private static List<FeatureHandle> handlesOf(final ConcreteMongoDriverInformation info) {
        return info.getDriverInformationList().stream()
                .flatMap(entry -> entry.getTelemetryHandles().stream())
                .toList();
    }

    private static long handleCountOf(final ConcreteMongoDriverInformation info) {
        return handlesOf(info).size();
    }

    private static ConcreteMongoDriverInformation namedInfo(final String name, final String version) {
        return (ConcreteMongoDriverInformation) MongoDriverInformation.builder().driverName(name).driverVersion(version).build();
    }

    /**
     * Builds one client metadata over one info object. The constructor captures the object under the write lock.
     */
    private static ClientMetadata metadataOf(final ConcreteMongoDriverInformation first) {
        return new ClientMetadata(null, first);
    }

    /**
     * Builds one client metadata over the first info object, and appends the rest. The constructor and each append capture the
     * object under the write lock.
     */
    private static ClientMetadata metadataOf(final ConcreteMongoDriverInformation first,
            final ConcreteMongoDriverInformation... rest) {
        ClientMetadata metadata = new ClientMetadata(null, first);
        for (ConcreteMongoDriverInformation info : rest) {
            metadata.append(info);
        }
        return metadata;
    }

    private static FeatureEntry entry(final String label, final String driverName) {
        return new FeatureEntry(label, driverName, MongoDriverVersion.VERSION);
    }
}
