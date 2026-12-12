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

import java.util.Objects;

import static com.mongodb.assertions.Assertions.notNull;

/**
 * One emitted feature of the telemetry POC: a label with the name and the version of the driver that reports it. The sampler collects
 * entries in a sorted set. Equality covers all three fields, so two integrations with one label and two versions emit two entries.
 * The order is label, then driver name, then driver version.
 * <p>
 * This class is not part of the public API and may be removed or changed at any time.
 */
final class FeatureEntry implements Comparable<FeatureEntry> {

    private final String label;
    private final String driverName;
    private final String driverVersion;

    FeatureEntry(final String label, final String driverName, final String driverVersion) {
        this.label = notNull("label", label);
        this.driverName = notNull("driverName", driverName);
        this.driverVersion = notNull("driverVersion", driverVersion);
    }

    String getLabel() {
        return label;
    }

    String getDriverName() {
        return driverName;
    }

    String getDriverVersion() {
        return driverVersion;
    }

    @Override
    public int compareTo(final FeatureEntry other) {
        int result = label.compareTo(other.label);
        if (result == 0) {
            result = driverName.compareTo(other.driverName);
        }
        if (result == 0) {
            result = driverVersion.compareTo(other.driverVersion);
        }
        return result;
    }

    @Override
    public boolean equals(final Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof FeatureEntry)) {
            return false;
        }
        FeatureEntry that = (FeatureEntry) o;
        return label.equals(that.label) && driverName.equals(that.driverName) && driverVersion.equals(that.driverVersion);
    }

    @Override
    public int hashCode() {
        return Objects.hash(label, driverName, driverVersion);
    }
}
