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

package com.mongodb.internal.connection;

import com.mongodb.MongoDriverInformation;
import com.mongodb.internal.build.MongoDriverVersion;
import com.mongodb.internal.client.DriverInformation;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.function.Function;
import java.util.stream.Collectors;

import static com.mongodb.assertions.Assertions.notNull;
import static java.lang.String.format;
import static java.lang.System.getProperty;

/**
 * The concrete driver information. The client metadata of a client copies the entries of this class into its list, and the feature
 * handles of the telemetry POC live on the entries. The class keeps its role in the handshake builder chain.
 * <p>
 * This class is not part of the public API and may be removed or changed at any time.
 */
public final class ConcreteMongoDriverInformation extends MongoDriverInformation {
    public static final DriverInformation INITIAL_DRIVER_INFORMATION =
            new DriverInformation(MongoDriverVersion.NAME, MongoDriverVersion.VERSION,
                    format("Java/%s/%s", getProperty("java.vendor", "unknown-vendor"),
                            getProperty("java.runtime.version", "unknown-version")));

    private final List<DriverInformation> driverInformationList;

    public ConcreteMongoDriverInformation(final List<DriverInformation> driverInformation) {
        // The class owns a private mutable copy. The register path can add one entry, and no caller can mutate the list.
        this.driverInformationList = new ArrayList<>(notNull("driverInformation", driverInformation));
    }

    /**
     * Adds one entry. The register path uses this method when the list is empty, so a handle always has an entry to live on.
     *
     * @param entry the entry to add
     */
    public void addEntry(final DriverInformation entry) {
        driverInformationList.add(entry);
    }

    @Override
    public List<String> getDriverNames() {
        return getDriverField(DriverInformation::getDriverName);
    }

    @Override
    public List<String> getDriverVersions() {
        return getDriverField(DriverInformation::getDriverVersion);
    }

    @Override
    public List<String> getDriverPlatforms() {
        return getDriverField(DriverInformation::getDriverPlatform);
    }

    public List<DriverInformation> getDriverInformationList() {
        return Collections.unmodifiableList(driverInformationList);
    }

    private List<String> getDriverField(final Function<DriverInformation, String> fieldSupplier) {
        return Collections.unmodifiableList(driverInformationList.stream()
                .map(fieldSupplier)
                .filter(Objects::nonNull)
                .collect(Collectors.toList()));
    }
}
