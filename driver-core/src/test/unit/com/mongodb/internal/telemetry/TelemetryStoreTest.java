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

import com.mongodb.MongoClientSettings;
import com.mongodb.client.model.Filters;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.LongAdder;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class TelemetryStoreTest {

    @BeforeEach
    public void clearStore() {
        assertTrue(TelemetryStore.isEnabled());
        TelemetryStore.drain();
    }

    @AfterEach
    public void restoreStore() {
        for (int i = 0; i < TelemetryStore.counters.length; i++) {
            if (TelemetryStore.counters[i] == null || TelemetryStore.counters[i].getClass() != LongAdder.class) {
                TelemetryStore.counters[i] = new LongAdder();
            }
        }
        TelemetryStore.setEnabledForTest(true);
        TelemetryStore.drain();
    }

    @Test
    public void sixteenThreadsGiveTheExactTotalOnOneCounter() throws Exception {
        int threads = 16;
        int incrementsPerThread = 1000;
        runInParallel(threads, () -> {
            for (int i = 0; i < incrementsPerThread; i++) {
                TelemetryStore.increment(ApiCounter.QUERY_BUILDERS);
            }
        });
        Map<String, Long> deltas = TelemetryStore.drain();
        assertEquals(threads * (long) incrementsPerThread, deltas.get("queryBuilders"));
    }

    @Test
    public void sixteenThreadsGiveTheExactTotalOnDistinctCounters() throws Exception {
        int threads = 16;
        ApiCounter[] counters = ApiCounter.values();
        runInParallel(threads, () -> {
            for (ApiCounter counter : counters) {
                TelemetryStore.increment(counter);
            }
        });
        Map<String, Long> deltas = TelemetryStore.drain();
        for (ApiCounter counter : counters) {
            assertEquals(threads, deltas.get(counter.key()), counter.key());
        }
    }

    @Test
    public void drainGivesTheDeltaAndResets() {
        TelemetryStore.increment(ApiCounter.QUERY_BUILDERS);
        TelemetryStore.increment(ApiCounter.QUERY_BUILDERS);
        TelemetryStore.increment(ApiCounter.QUERY_RAW);
        Map<String, Long> deltas = TelemetryStore.drain();
        assertEquals(2L, deltas.get("queryBuilders"));
        assertEquals(1L, deltas.get("queryRaw"));
    }

    @Test
    public void theSecondDrainInTheSameIntervalIsEmpty() {
        TelemetryStore.increment(ApiCounter.QUERY_BUILDERS);
        TelemetryStore.drain();
        assertTrue(TelemetryStore.drain().isEmpty());
    }

    @Test
    public void zeroSuppressionOmitsEveryZeroCounter() {
        TelemetryStore.increment(ApiCounter.BULK_WRITE_CLIENT);
        Map<String, Long> deltas = TelemetryStore.drain();
        assertEquals(1, deltas.size());
        assertEquals(1L, deltas.get("bulkWriteClient"));
    }

    @Test
    public void theKillSwitchMakesIncrementANoOp() {
        TelemetryStore.setEnabledForTest(false);
        TelemetryStore.increment(ApiCounter.QUERY_BUILDERS);
        TelemetryStore.increment(ApiCounter.QUERY_RAW);
        assertTrue(TelemetryStore.drain().isEmpty());
    }

    @Test
    public void aBrokenCounterDoesNotBreakTheInstrumentedCall() {
        TelemetryStore.counters[ApiCounter.QUERY_BUILDERS.ordinal()] = new ThrowingLongAdder();
        // The render is a real instrumented call site. It must succeed with a broken counter.
        assertNotNull(Filters.eq("x", 1).toBsonDocument(Object.class, MongoClientSettings.getDefaultCodecRegistry()));
        TelemetryStore.increment(ApiCounter.QUERY_RAW);
        Map<String, Long> deltas = TelemetryStore.drain();
        assertEquals(1L, deltas.get("queryRaw"));
    }

    @Test
    public void aNullCounterDoesNotBreakTheInstrumentedCall() {
        TelemetryStore.counters[ApiCounter.QUERY_BUILDERS.ordinal()] = null;
        TelemetryStore.increment(ApiCounter.QUERY_BUILDERS);
        TelemetryStore.increment(ApiCounter.QUERY_RAW);
        Map<String, Long> deltas = TelemetryStore.drain();
        assertEquals(1L, deltas.get("queryRaw"));
    }

    private static void runInParallel(final int threads, final Runnable task) throws Exception {
        CountDownLatch startGate = new CountDownLatch(1);
        ExecutorService executor = Executors.newFixedThreadPool(threads);
        try {
            for (int i = 0; i < threads; i++) {
                executor.submit(() -> {
                    startGate.await();
                    task.run();
                    return null;
                });
            }
            startGate.countDown();
            executor.shutdown();
            assertTrue(executor.awaitTermination(30, SECONDS));
        } finally {
            executor.shutdownNow();
        }
    }

    private static final class ThrowingLongAdder extends LongAdder {
        @Override
        public void increment() {
            throw new IllegalStateException("fault injection");
        }

        @Override
        public void add(final long x) {
            throw new IllegalStateException("fault injection");
        }

        @Override
        public long sum() {
            throw new IllegalStateException("fault injection");
        }

        @Override
        public long sumThenReset() {
            throw new IllegalStateException("fault injection");
        }

        @Override
        public long longValue() {
            throw new IllegalStateException("fault injection");
        }
    }
}
