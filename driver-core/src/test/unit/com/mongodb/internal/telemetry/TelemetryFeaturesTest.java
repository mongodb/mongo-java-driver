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
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The single-path feature-label store. The public registration path is MongoDriverInformation.register. There is no internal label
 * enum and no separate latch array.
 */
public class TelemetryFeaturesTest {

    @BeforeEach
    @AfterEach
    public void resetLabels() {
        TelemetryStore.setEnabledForTest(true);
        TelemetryFeatures.resetForTest();
    }

    @Test
    public void thePublicRegisterPathReturnsAWorkingHandle() {
        FeatureHandle handle = MongoDriverInformation.builder().build().register("spring");
        assertEquals(List.of(), TelemetryFeatures.latchedLabels());
        handle.used();
        assertEquals(List.of("spring"), TelemetryFeatures.latchedLabels());
    }

    @Test
    public void aHandleLatchesOnceAndStaysLatched() {
        FeatureHandle handle = TelemetryFeatures.register("spring");
        handle.used();
        handle.used();
        handle.used();
        assertEquals(List.of("spring"), TelemetryFeatures.latchedLabels());
        assertEquals(List.of("spring"), TelemetryFeatures.latchedLabels());
    }

    @Test
    public void twoHandlesWithTheSameLabelDedupInTheEmitList() {
        TelemetryFeatures.register("spring").used();
        TelemetryFeatures.register("spring").used();
        assertEquals(List.of("spring"), TelemetryFeatures.latchedLabels());
    }

    @Test
    public void theEmitListIsSortedAndDeduped() {
        TelemetryFeatures.register("zeta").used();
        TelemetryFeatures.register("alpha").used();
        TelemetryFeatures.register("alpha").used();
        assertEquals(List.of("alpha", "zeta"), TelemetryFeatures.latchedLabels());
    }

    @Test
    public void theKillSwitchSuppressesTheLabels() {
        FeatureHandle latched = TelemetryFeatures.register("gridfs");
        latched.used();
        TelemetryStore.setEnabledForTest(false);
        try {
            TelemetryFeatures.register("changeStreams").used();
            assertEquals(List.of(), TelemetryFeatures.latchedLabels());
        } finally {
            TelemetryStore.setEnabledForTest(true);
        }
        // The first latch survived the switch: delivery is resend-always and nothing is cleared.
        // The use under the switch did not latch.
        assertEquals(List.of("gridfs"), TelemetryFeatures.latchedLabels());
    }

    @Test
    public void aUsedHandleNeverThrows() {
        FeatureHandle handle = TelemetryFeatures.register("spring");
        for (int i = 0; i < 1000; i++) {
            handle.used();
        }
        assertEquals(List.of("spring"), TelemetryFeatures.latchedLabels());
    }

    @Test
    public void sixteenThreadsOnOneHandleLatchItOnce() throws Exception {
        int threads = 16;
        FeatureHandle handle = TelemetryFeatures.register("spring");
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
        assertEquals(List.of("spring"), TelemetryFeatures.latchedLabels());
    }

    @Test
    public void aBrokenHandleSetDoesNotBreakTheEmitList() {
        FeatureHandle handle = TelemetryFeatures.register("gridfs");
        handle.used();
        Set<DriverFeatureHandle> original = TelemetryFeatures.handles;
        TelemetryFeatures.handles = null;
        try {
            assertEquals(List.of(), TelemetryFeatures.latchedLabels());
        } finally {
            TelemetryFeatures.handles = original;
        }
        // The handle latch survived: used() never touches the set.
        assertEquals(List.of("gridfs"), TelemetryFeatures.latchedLabels());
    }
}
