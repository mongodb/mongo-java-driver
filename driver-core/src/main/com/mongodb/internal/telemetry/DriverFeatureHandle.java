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

import java.util.concurrent.atomic.AtomicBoolean;

import static com.mongodb.assertions.Assertions.notNull;

/**
 * The handle of one feature label of the telemetry POC. {@code MongoDriverInformation.register} creates the handle. The handle is a
 * pure latch: it flips once, then stays flipped. It holds no reference to the object that registers it. The sampler reads the driver
 * name and the driver version from the info object that lists the handle.
 * <p>
 * {@link #used()} touches only the handle's own {@link AtomicBoolean}. No set is touched on any use path, first use included.
 * <p>
 * This class is not part of the public API and may be removed or changed at any time.
 */
public final class DriverFeatureHandle implements FeatureHandle {

    final String label;
    private final AtomicBoolean used = new AtomicBoolean(false);

    public DriverFeatureHandle(final String label) {
        this.label = notNull("label", label);
    }

    /**
     * Flips the latch on first use. The method is one cheap read in the steady state. The method never throws.
     */
    @Override
    public void used() {
        if (!used.get()) {
            used.compareAndSet(false, true);
        }
    }

    /**
     * Reports whether the latch is flipped. The sampler calls this method once per window.
     *
     * @return true when the feature was used at least once
     */
    boolean usedFlag() {
        return used.get();
    }

    /**
     * Unflips the latch. Only tests call this method: a test resets the handles that it owns.
     */
    void resetLatch() {
        used.set(false);
    }
}
