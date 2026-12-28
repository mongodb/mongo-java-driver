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
package com.mongodb.internal.client;

import com.mongodb.FeatureHandle;
import com.mongodb.lang.Nullable;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;

public final class DriverInformation {
    @Nullable
    private final String driverName;
    @Nullable
    private final String driverVersion;
    @Nullable
    private final String driverPlatform;
    // The feature-label handles of the telemetry POC. The handles live on the entry. The list takes no part in equals or hashCode:
    // two equal-value entries stay equal, and their handles are telemetry state only.
    private final List<FeatureHandle> telemetryHandles = new CopyOnWriteArrayList<>();

    public DriverInformation(@Nullable final String driverName,
            @Nullable final String driverVersion,
            @Nullable final String driverPlatform) {
        this.driverName = driverName == null || driverName.isEmpty() ? null : driverName;
        this.driverVersion = driverVersion == null || driverVersion.isEmpty() ? null : driverVersion;
        this.driverPlatform = driverPlatform == null || driverPlatform.isEmpty() ? null : driverPlatform;
    }

    @Nullable
    public String getDriverName() {
        return driverName;
    }

    @Nullable
    public String getDriverVersion() {
        return driverVersion;
    }

    @Nullable
    public String getDriverPlatform() {
        return driverPlatform;
    }

    /**
     * Records one feature-label handle on this entry. The telemetry POC uses this list: the client metadata list is the only label
     * store, and the sampler reads the handles of the entries through the locked visitor.
     *
     * @param handle the handle to record
     */
    public void addTelemetryHandle(final FeatureHandle handle) {
        telemetryHandles.add(handle);
    }

    /**
     * Gets the feature-label handles that this entry records.
     *
     * @return the recorded handles
     */
    public List<FeatureHandle> getTelemetryHandles() {
        return telemetryHandles;
    }

    @Override
    public boolean equals(final Object o) {
        if (o == null || getClass() != o.getClass()) {
            return false;
        }

        final DriverInformation that = (DriverInformation) o;
        return Objects.equals(driverName, that.driverName)
                && Objects.equals(driverVersion, that.driverVersion)
                && Objects.equals(driverPlatform, that.driverPlatform);
    }

    @Override
    public int hashCode() {
        int result = Objects.hashCode(driverName);
        result = 31 * result + Objects.hashCode(driverVersion);
        result = 31 * result + Objects.hashCode(driverPlatform);
        return result;
    }

    @Override
    public String toString() {
        return "DriverInformation{"
                + "driverName='" + driverName + '\''
                + ", driverVersion='" + driverVersion + '\''
                + ", driverPlatform='" + driverPlatform + '\''
                + '}';
    }
}
