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

import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.LongAdder;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class TelemetryStoreTest {

    private TelemetryStore store;

    @BeforeEach
    public void clearStore() {
        store = TelemetryStore.create();
    }

    @AfterEach
    public void restoreStore() {
        for (int i = 0; i < store.counters.length; i++) {
            if (store.counters[i] == null || store.counters[i].getClass() != LongAdder.class) {
                store.counters[i] = new LongAdder();
            }
        }
        TelemetryStore.NONE.drain();
    }

    @Test
    public void sixteenThreadsGiveTheExactTotalOnOneCounter() throws Exception {
        int threads = 16;
        int incrementsPerThread = 1000;
        runInParallel(threads, () -> {
            for (int i = 0; i < incrementsPerThread; i++) {
                store.increment(ApiCounter.QUERY_BUILDERS);
            }
        });
        Map<String, Long> deltas = store.drain();
        assertEquals(threads * (long) incrementsPerThread, deltas.get("queryBuilders"));
    }

    @Test
    public void mqlBuildersIsTheLastKeyInRegistryOrder() {
        ApiCounter[] counters = ApiCounter.values();
        assertEquals(ApiCounter.MQL_BUILDERS, counters[counters.length - 1]);
        assertEquals("mqlBuilders", ApiCounter.MQL_BUILDERS.key());
    }

    @Test
    public void sixteenThreadsGiveTheExactTotalOnDistinctCounters() throws Exception {
        int threads = 16;
        ApiCounter[] counters = ApiCounter.values();
        runInParallel(threads, () -> {
            for (ApiCounter counter : counters) {
                store.increment(counter);
            }
        });
        Map<String, Long> deltas = store.drain();
        for (ApiCounter counter : counters) {
            assertEquals(threads, deltas.get(counter.key()), counter.key());
        }
    }

    @Test
    public void drainGivesTheDeltaAndResets() {
        store.increment(ApiCounter.QUERY_BUILDERS);
        store.increment(ApiCounter.QUERY_BUILDERS);
        store.increment(ApiCounter.QUERY_RAW);
        Map<String, Long> deltas = store.drain();
        assertEquals(2L, deltas.get("queryBuilders"));
        assertEquals(1L, deltas.get("queryRaw"));
    }

    @Test
    public void theSecondDrainInTheSameIntervalIsEmpty() {
        store.increment(ApiCounter.QUERY_BUILDERS);
        store.drain();
        assertTrue(store.drain().isEmpty());
    }

    @Test
    public void zeroSuppressionOmitsEveryZeroCounter() {
        store.increment(ApiCounter.BULK_WRITE_CLIENT);
        Map<String, Long> deltas = store.drain();
        assertEquals(1, deltas.size());
        assertEquals(1L, deltas.get("bulkWriteClient"));
    }

    @Test
    public void theNoneStoreCountsNothing() {
        TelemetryStore.NONE.increment(ApiCounter.QUERY_BUILDERS);
        assertTrue(TelemetryStore.NONE.drain().isEmpty());
    }

    @Test
    public void createStartsNoThread() {
        // The store allocates the LongAdder objects and the counter array, and nothing else. No thread and no executor.
        // The test JVM starts and stops housekeeping threads of its own at any time, so the check looks at the threads that a store
        // or an executor would start: a telemetry thread, a default Thread-n thread or a pool-n thread.
        Set<Thread> before = Thread.getAllStackTraces().keySet();
        TelemetryStore created = TelemetryStore.create();
        Set<Thread> after = new HashSet<>(Thread.getAllStackTraces().keySet());
        after.removeAll(before);
        for (Thread thread : after) {
            String name = thread.getName();
            assertFalse(name.toLowerCase().contains("telemetry") || name.startsWith("Thread-") || name.startsWith("pool-"),
                    "The store started the thread " + name);
        }
    }

    @Test
    public void aBrokenCounterDoesNotBreakTheInstrumentedCall() {
        store.counters[ApiCounter.QUERY_BUILDERS.ordinal()] = new ThrowingLongAdder();
        // The render is a real instrumented call site. It must succeed with a broken counter. The render carries no client store,
        // so it counts on NONE. The fault injection reaches the store directly.
        assertNotNull(Filters.eq("x", 1).toBsonDocument(Object.class, MongoClientSettings.getDefaultCodecRegistry()));
        store.increment(ApiCounter.QUERY_RAW);
        Map<String, Long> deltas = store.drain();
        assertEquals(1L, deltas.get("queryRaw"));
    }

    @Test
    public void aNullCounterDoesNotBreakTheInstrumentedCall() {
        store.counters[ApiCounter.QUERY_BUILDERS.ordinal()] = null;
        store.increment(ApiCounter.QUERY_BUILDERS);
        store.increment(ApiCounter.QUERY_RAW);
        Map<String, Long> deltas = store.drain();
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
