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

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.LongAdder;

/**
 * The counter store of the telemetry POC. The store holds one {@link LongAdder} for each {@link ApiCounter} value.
 * <p>
 * An instrumented call site reports one API use with {@link #increment}. The method never throws. The method does not allocate. A broken
 * counter cannot break the instrumented API.
 * <p>
 * {@link #drain} reads the counters and resets them. The result holds the deltas since the previous drain. The result omits a counter
 * with delta zero.
 * <p>
 * POC scope: one global static store serves all clients. The real design uses one store per {@code MongoClient}. See
 * {@code java-driver-telemetry-implementation.md}.
 * <p>
 * This class is not part of the public API and may be removed or changed at any time.
 */
public final class TelemetryStore {

    /**
     * The system property that disables the complete feature. The value {@code false} turns every counter into a no-op.
     */
    public static final String ENABLED_PROPERTY = "mongodb.telemetryPoc.enabled";

    /**
     * The system property that sets the sample interval in milliseconds. The default is 3600000.
     */
    public static final String INTERVAL_PROPERTY = "mongodb.telemetryPoc.intervalMs";

    /**
     * The default sample interval: one hour.
     */
    public static final long DEFAULT_INTERVAL_MS = 3600000L;

    private static volatile boolean enabled = parseEnabledProperty();

    /**
     * The counters, indexed by {@link ApiCounter} ordinal. The array is visible to tests in this package. A test can corrupt one element
     * for fault injection.
     */
    static final LongAdder[] counters = new LongAdder[ApiCounter.values().length];

    static {
        try {
            for (int i = 0; i < counters.length; i++) {
                counters[i] = new LongAdder();
            }
            if (enabled) {
                TelemetrySampler.start(parseIntervalProperty());
            }
        } catch (final Throwable t) {
            // The class init must not fail. A failed class init makes every instrumented call site throw.
        }
    }

    private TelemetryStore() {
    }

    /**
     * Gets the state of the kill switch.
     *
     * @return true when the instrumentation is enabled
     */
    public static boolean isEnabled() {
        return enabled;
    }

    /**
     * Reports one API use. The method never throws and never allocates.
     *
     * @param counter the counter to increment
     */
    public static void increment(final ApiCounter counter) {
        if (!enabled) {
            return;
        }
        try {
            counters[counter.ordinal()].increment();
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
    public static Map<String, Long> drain() {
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
     * Sets the kill switch. Tests use this method. A production user sets the system property before the first use of the store.
     *
     * @param value the new state of the kill switch
     */
    static void setEnabledForTest(final boolean value) {
        enabled = value;
    }

    private static boolean parseEnabledProperty() {
        try {
            return Boolean.parseBoolean(System.getProperty(ENABLED_PROPERTY, "true"));
        } catch (final Throwable t) {
            return true;
        }
    }

    private static long parseIntervalProperty() {
        try {
            return Long.parseLong(System.getProperty(INTERVAL_PROPERTY, String.valueOf(DEFAULT_INTERVAL_MS)));
        } catch (final NumberFormatException e) {
            return DEFAULT_INTERVAL_MS;
        }
    }
}
