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
import com.mongodb.internal.VisibleForTesting;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The feature-label store of the telemetry POC. There is one registration path: {@link #register}, reached through the public
 * {@code MongoDriverInformation.register} method. The driver's own features register through the same path: each feature class holds
 * its handle in a private static field and registers at class initialization. There is no driver-internal label enum and no separate
 * latch array. One mechanism, one path, internal and external alike.
 * <p>
 * The store keeps one set of {@link DriverFeatureHandle} handles, built on {@link ConcurrentHashMap#newKeySet()}. Registration is the
 * only writer: one add per label, on the cold path. A use path touches only the handle's own latch.
 * <p>
 * Every label is a latch. Delivery is resend-always: every sample line carries every latched label. Nothing is cleared, and no line
 * depends on a previous line. A later clientUpdate carries the complete current value, not a delta.
 * <p>
 * The set of handles does not dedup by label: two integrations can register the same label. The emitter dedups by label when it builds
 * the list, and sorts the list, so the line is deterministic.
 * <p>
 * The kill switch of {@link TelemetryStore} suppresses the labels too: a use under the switch does not latch, and the emit list is
 * empty while the switch is off. The latches survive: the labels ship again after the switch returns on.
 * <p>
 * This class is not part of the public API and may be removed or changed at any time.
 */
public final class TelemetryFeatures {

    static Set<DriverFeatureHandle> handles = ConcurrentHashMap.newKeySet();

    private TelemetryFeatures() {
    }

    /**
     * Registers one feature label and returns its handle. The public {@code MongoDriverInformation.register} method delegates here.
     * The method is the only writer of the store: one add per label, on the cold path.
     *
     * @param label the label name of the feature
     * @return the handle of the label
     */
    public static FeatureHandle register(final String label) {
        DriverFeatureHandle handle = new DriverFeatureHandle(label);
        handles.add(handle);
        return handle;
    }

    /**
     * Gets every latched label, deduped by label, in sorted order. The list is empty when the kill switch is off. The method never
     * clears anything: the same labels ship in every window until the process ends.
     *
     * @return the latched labels, deduped and sorted
     */
    public static List<String> latchedLabels() {
        if (!TelemetryStore.isEnabled()) {
            return new ArrayList<>();
        }
        try {
            Set<String> deduped = new TreeSet<>();
            for (DriverFeatureHandle handle : handles) {
                if (handle.usedFlag()) {
                    deduped.add(handle.label);
                }
            }
            return new ArrayList<>(deduped);
        } catch (final Throwable t) {
            // A broken label store must not break the sampler.
            return new ArrayList<>();
        }
    }

    /**
     * Unlatches every handle. Tests use this method to isolate label assertions: a handle registered by an earlier test stays
     * registered, but its latch resets. A production process never clears a latch.
     */
    @VisibleForTesting(otherwise = VisibleForTesting.AccessModifier.PRIVATE)
    public static void resetForTest() {
        for (DriverFeatureHandle handle : handles) {
            handle.resetLatch();
        }
    }
}
