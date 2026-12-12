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

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.LongAdder;

/**
 * The counter store of the telemetry POC. One client owns one store. The store holds one {@link LongAdder} for each {@link ApiCounter}
 * value. The store starts no thread and owns no sampler.
 * <p>
 * An instrumented call site reports one API use with {@link #increment}. The method never throws. The method does not allocate. A broken
 * counter cannot break the instrumented API.
 * <p>
 * {@link #drain} reads the counters and resets them. The result holds the deltas since the previous drain. The result omits a counter
 * with delta zero.
 * <p>
 * The static {@link #NONE} instance is the no-op store. A render that reaches no client store counts on {@code NONE}, and
 * {@code NONE} counts nothing.
 * <p>
 * The store holds counters only. The labels live on the {@code DriverInformation} entries of the {@code ClientMetadata} of the client.
 * The sampler is a demo object in the test source set. It drains a store through {@link #drain} and reads the labels through the
 * client metadata of the client. Client construction creates no telemetry thread, and client close touches no telemetry thread.
 * <p>
 * This class is not part of the public API and may be removed or changed at any time.
 */
public class TelemetryStore {

    /**
     * The handle that does nothing. The handles of a store start as this handle, and the no-op store keeps it.
     */
    private static final FeatureHandle NO_OP_FEATURE = () -> {
    };

    /**
     * The no-op store. A render outside a client counts on this store. The store is a pure no-op: {@link #increment} does nothing,
     * {@link #drain} returns an empty map, and the store allocates no counters.
     */
    public static final TelemetryStore NONE = new NoopStore();

    /**
     * The handles of the driver feature labels of the client. The client metadata sets them once, at construction. Before that, and on
     * the no-op store, each handle does nothing.
     */
    private volatile FeatureHandle changeStreamsFeature = NO_OP_FEATURE;
    private volatile FeatureHandle coreTxnFeature = NO_OP_FEATURE;
    private volatile FeatureHandle convTxnFeature = NO_OP_FEATURE;

    /**
     * The counters, indexed by {@link ApiCounter} ordinal. The array is visible to tests in this package. A test can corrupt one element
     * for fault injection. The no-op store allocates no counters.
     */
    @SuppressWarnings("checkstyle:VisibilityModifier")
    final LongAdder[] counters = new LongAdder[ApiCounter.values().length];

    /**
     * Creates the store of one client. The store starts no thread. The method never throws.
     *
     * @return the new store
     */
    public static TelemetryStore create() {
        try {
            // TODO: gate on the opt-out flag from MongoClientSettings (DRIVERS-3176)
            TelemetryStore store = new TelemetryStore();
            for (int i = 0; i < store.counters.length; i++) {
                store.counters[i] = new LongAdder();
            }
            return store;
        } catch (final Throwable t) {
            // Store creation must not fail. A failed creation would break client construction.
            return NONE;
        }
    }

    /**
     * Reports one API use. The method never throws and never allocates. A broken counter cannot break the instrumented API.
     *
     * @param counter the counter to increment
     */
    public void increment(final ApiCounter counter) {
        try {
            counters[counter.ordinal()].increment();
        } catch (final Throwable t) {
            // A broken counter must not break the instrumented API. Do not propagate the failure.
        }
    }

    /**
     * Reports a count of API uses. The method never throws. A broken counter cannot break the instrumented API.
     *
     * @param counter the counter to add to
     * @param delta the number of uses to add
     */
    public void add(final ApiCounter counter, final long delta) {
        try {
            counters[counter.ordinal()].add(delta);
        } catch (final Throwable t) {
            // A broken counter must not break the instrumented API. Do not propagate the failure.
        }
    }

    /**
     * Reads every counter and resets it. The result holds the delta since the previous drain. The result omits a counter with delta
     * zero. An interval with no use gives an empty result.
     *
     * @return the non-zero deltas, keyed by counter name, in registry order
     */
    public Map<String, Long> drain() {
        Map<String, Long> deltas = new LinkedHashMap<>();
        for (ApiCounter counter : ApiCounter.values()) {
            try {
                long delta = counters[counter.ordinal()].sumThenReset();
                if (delta != 0) {
                    deltas.put(counter.key(), delta);
                }
            } catch (final Throwable t) {
                // A broken counter loses its delta. The other counters keep theirs.
            }
        }
        return deltas;
    }

    /**
     * Sets the handles of the driver feature labels. The client metadata calls this method once, at construction. The no-op store
     * ignores the call.
     *
     * @param changeStreams the handle of the change streams label
     * @param coreTxn the handle of the core transaction label
     * @param convTxn the handle of the convenient transaction label
     */
    public void setDriverFeatures(final FeatureHandle changeStreams, final FeatureHandle coreTxn, final FeatureHandle convTxn) {
        this.changeStreamsFeature = changeStreams;
        this.coreTxnFeature = coreTxn;
        this.convTxnFeature = convTxn;
    }

    /**
     * Gets the handle of the change streams label. The handle does nothing until the client metadata sets it.
     *
     * @return the handle
     */
    public FeatureHandle changeStreamsFeature() {
        return changeStreamsFeature;
    }

    /**
     * Gets the handle of the core transaction label. The handle does nothing until the client metadata sets it.
     *
     * @return the handle
     */
    public FeatureHandle coreTxnFeature() {
        return coreTxnFeature;
    }

    /**
     * Gets the handle of the convenient transaction label. The handle does nothing until the client metadata sets it.
     *
     * @return the handle
     */
    public FeatureHandle convTxnFeature() {
        return convTxnFeature;
    }

    private TelemetryStore() {
    }

    /**
     * The no-op store. The increment does nothing, the drain returns an empty map, and no counter is allocated. The subclass keeps the
     * flag off the public class.
     */
    private static final class NoopStore extends TelemetryStore {

        private NoopStore() {
        }

        @Override
        public void increment(final ApiCounter counter) {
            // The no-op store counts nothing.
        }

        @Override
        public void setDriverFeatures(final FeatureHandle changeStreams, final FeatureHandle coreTxn, final FeatureHandle convTxn) {
            // The no-op store keeps no handles. The shared instance must not take a handle of one client.
        }

        @Override
        public void add(final ApiCounter counter, final long delta) {
            // The no-op store counts nothing.
        }

        @Override
        public Map<String, Long> drain() {
            return Collections.emptyMap();
        }
    }
}
