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

import com.mongodb.FeatureHandle;
import com.mongodb.MongoDriverInformation;
import com.mongodb.annotations.ThreadSafe;
import com.mongodb.internal.VisibleForTesting;
import com.mongodb.internal.client.DriverInformation;
import com.mongodb.internal.telemetry.DriverFeatureHandle;
import com.mongodb.internal.telemetry.TelemetryStore;
import com.mongodb.lang.Nullable;
import org.bson.BsonBinaryWriter;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonString;
import org.bson.BsonValue;
import org.bson.codecs.BsonDocumentCodec;
import org.bson.codecs.EncoderContext;
import org.bson.io.BasicOutputBuffer;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Consumer;
import java.util.function.Function;

import static com.mongodb.assertions.Assertions.isTrueArgument;
import static com.mongodb.internal.Locks.withLock;
import static com.mongodb.internal.connection.ConcreteMongoDriverInformation.INITIAL_DRIVER_INFORMATION;
import static com.mongodb.internal.connection.FaasEnvironment.getFaasEnvironment;
import static java.lang.System.getProperty;
import static java.nio.file.Paths.get;

/**
 * Represents metadata of the current MongoClient.
 *
 * Metadata is used to identify the client in the server logs and metrics.
 *
 * <p>The metadata holds the list of the {@link DriverInformation} entries that contributed to it, captured at construction and on
 * every {@link #append}. The feature-label handles of the telemetry POC live on the entries. Readers reach the list only through
 * {@link #readDriverInformationList}, which runs the reader under the read lock.</p>
 *
 * <p>This class is not part of the public API and may be removed or changed at any time</p>
 */
@ThreadSafe
public class ClientMetadata {
    private static final String SEPARATOR = "|";
    private static final int MAXIMUM_CLIENT_METADATA_ENCODED_SIZE = 512;
    private final ReentrantReadWriteLock readWriteLock = new ReentrantReadWriteLock();
    private final String applicationName;
    private final List<DriverInformation> driverInformationList;
    private final TelemetryStore telemetryStore;
    // The canonical handle of each label of this client. The map is used only under the write lock, in the constructor and in append.
    private final Map<String, DriverFeatureHandle> canonicalHandles = new HashMap<>();
    private BsonDocument clientMetadataBsonDocument;

    public ClientMetadata(@Nullable final String applicationName, final MongoDriverInformation mongoDriverInformation) {
        this(applicationName, mongoDriverInformation, TelemetryStore.NONE);
    }

    /**
     * Creates the metadata of one client. The driver feature handles of the client are created here, once, and they live on the initial
     * entry, which this client owns. The handles are set on the telemetry store of the client.
     *
     * @param applicationName the application name
     * @param mongoDriverInformation the driver information of the client
     * @param telemetryStore the telemetry store of the client
     */
    public ClientMetadata(@Nullable final String applicationName, final MongoDriverInformation mongoDriverInformation,
                          final TelemetryStore telemetryStore) {
        this.applicationName = applicationName;
        this.telemetryStore = telemetryStore;
        this.driverInformationList = new ArrayList<>();
        withLock(readWriteLock.writeLock(), () -> {
            DriverInformation initial = new DriverInformation(INITIAL_DRIVER_INFORMATION.getDriverName(),
                    INITIAL_DRIVER_INFORMATION.getDriverVersion(), INITIAL_DRIVER_INFORMATION.getDriverPlatform());
            driverInformationList.add(initial);
            driverInformationList.addAll(((ConcreteMongoDriverInformation) mongoDriverInformation).getDriverInformationList());
            if (this.telemetryStore != TelemetryStore.NONE) {
                registerDriverFeatures(initial);
            }
            for (DriverInformation entry : driverInformationList) {
                for (FeatureHandle handle : entry.getTelemetryHandles()) {
                    registerLabel(handle);
                }
            }
            this.clientMetadataBsonDocument = createClientMetadataDocument(applicationName, driverInformationList);
        });
    }

    private void registerDriverFeatures(final DriverInformation initial) {
        DriverFeatureHandle changeStreams = new DriverFeatureHandle("changeStreams");
        DriverFeatureHandle coreTxn = new DriverFeatureHandle("coreTxn");
        DriverFeatureHandle convTxn = new DriverFeatureHandle("convTxn");
        for (DriverFeatureHandle handle : new DriverFeatureHandle[] {changeStreams, coreTxn, convTxn}) {
            canonicalHandles.put(handle.getLabel(), handle);
            initial.addTelemetryHandle(handle);
        }
        telemetryStore.setDriverFeatures(changeStreams, coreTxn, convTxn);
    }

    /**
     * Returns mutable BsonDocument that represents the client metadata.
     */
    public BsonDocument getBsonDocument() {
        return withLock(readWriteLock.readLock(), () -> clientMetadataBsonDocument);
    }

    /**
     * Appends the entries of the given driver information. The method adds a new entry when no equal-value entry exists. On a value
     * collision with a distinct entry, the method replaces the kept entry with a client-owned clone and merges the handles of both
     * entries onto the clone. The method never mutates a shared entry, so the labels of one client never bleed into another client.
     *
     * @param mongoDriverInformationToAppend the driver information to append
     * @return true when the list changed and the handshake document was rebuilt
     */
    public boolean append(final MongoDriverInformation mongoDriverInformationToAppend) {
        return withLock(readWriteLock.writeLock(), () -> {
            ConcreteMongoDriverInformation concreteInfo = (ConcreteMongoDriverInformation) mongoDriverInformationToAppend;
            boolean hasAddedNewData = false;
            for (DriverInformation driverInformation : concreteInfo.getDriverInformationList()) {
                int index = indexOfEqualValue(driverInformation);
                if (index < 0) {
                    // The entry is new. The handles ride the entry reference, so they come along with the entry. A handle whose label
                    // the client already has shares the latch of the canonical handle, and the client keeps a client-owned copy of
                    // the entry without that handle. The shared entry stays untouched.
                    DriverInformation toAdd = driverInformation;
                    boolean hasDuplicate = false;
                    for (FeatureHandle handle : driverInformation.getTelemetryHandles()) {
                        hasDuplicate |= !registerLabel(handle);
                    }
                    if (hasDuplicate) {
                        toAdd = new DriverInformation(driverInformation.getDriverName(), driverInformation.getDriverVersion(),
                                driverInformation.getDriverPlatform());
                        for (FeatureHandle handle : driverInformation.getTelemetryHandles()) {
                            if (canonicalHandles.get(((DriverFeatureHandle) handle).getLabel()) == handle) {
                                toAdd.addTelemetryHandle(handle);
                            }
                        }
                    }
                    hasAddedNewData = true;
                    driverInformationList.add(toAdd);
                } else if (driverInformationList.get(index) != driverInformation) {
                    // The value semantics stay: one entry per value. The clone is a client-owned copy. The handles of the kept entry
                    // and the new handles of the incoming entry merge onto the clone. A new handle whose label the client already has
                    // adds no handle, and shares the latch of the kept handle. The shared entries stay untouched.
                    DriverInformation kept = driverInformationList.get(index);
                    DriverInformation clone = new DriverInformation(kept.getDriverName(), kept.getDriverVersion(),
                            kept.getDriverPlatform());
                    for (FeatureHandle handle : kept.getTelemetryHandles()) {
                        clone.addTelemetryHandle(handle);
                    }
                    for (FeatureHandle handle : driverInformation.getTelemetryHandles()) {
                        if (registerLabel(handle)) {
                            clone.addTelemetryHandle(handle);
                        }
                    }
                    driverInformationList.set(index, clone);
                }
            }
            if (hasAddedNewData) {
                clientMetadataBsonDocument = createClientMetadataDocument(applicationName, driverInformationList);
            }
            return hasAddedNewData;
        });
    }

    /**
     * Registers the label of the handle for this client. A new label makes the handle the canonical handle of the label. A known label
     * makes the handle share the latch of the canonical handle. The method runs on the cold path, under the write lock.
     * The cast is unconditional: {@link DriverFeatureHandle} is the only implementation of {@link FeatureHandle}.
     *
     * @param handle the incoming handle
     * @return true when the label is new, and false when the client already has the label
     */
    private boolean registerLabel(final FeatureHandle handle) {
        DriverFeatureHandle incoming = (DriverFeatureHandle) handle;
        DriverFeatureHandle canonical = canonicalHandles.putIfAbsent(incoming.getLabel(), incoming);
        if (canonical == null) {
            return true;
        }
        if (canonical != incoming) {
            incoming.shareLatchOf(canonical);
        }
        return false;
    }

    private int indexOfEqualValue(final DriverInformation entry) {
        for (int i = 0; i < driverInformationList.size(); i++) {
            if (driverInformationList.get(i).equals(entry)) {
                return i;
            }
        }
        return -1;
    }

    /**
     * Runs the reader under the read lock, over the live list of the {@link DriverInformation} entries that contributed to this
     * metadata. The handles of the telemetry POC live on the entries. The reader must not block, must not print, must not call user
     * code, and must not retain the list.
     *
     * @param reader the function to apply to the list
     * @param <T> the result type of the reader
     * @return the result of the reader
     */
    public <T> T readDriverInformationList(final Function<List<DriverInformation>, T> reader) {
        return withLock(readWriteLock.readLock(), () -> reader.apply(driverInformationList));
    }

    private static BsonDocument createClientMetadataDocument(@Nullable final String applicationName,
                                                             final List<DriverInformation> driverInformationList) {
        if (applicationName != null) {
            isTrueArgument("applicationName UTF-8 encoding length <= 128",
                    applicationName.getBytes(StandardCharsets.UTF_8).length <= 128);
        }

        // client fields are added in "preservation" order:
        BsonDocument clientMetadata = new BsonDocument();
        tryWithLimit(clientMetadata, d -> putAtPath(d, "application.name", applicationName));

        // required fields:
        tryWithLimit(clientMetadata, d -> {
            putAtPath(d, "driver.name", INITIAL_DRIVER_INFORMATION.getDriverName());
            putAtPath(d, "driver.version", INITIAL_DRIVER_INFORMATION.getDriverVersion());
        });
        tryWithLimit(clientMetadata, d -> putAtPath(d, "os.type", getOperatingSystemType(getOperatingSystemName())));
        // full driver information:
        ConcreteMongoDriverInformation mongoDriverInformation = new ConcreteMongoDriverInformation(driverInformationList);
        tryWithLimit(clientMetadata, d -> {
            putAtPath(d, "driver.name", listToString(mongoDriverInformation.getDriverNames()));
            putAtPath(d, "driver.version", listToString(mongoDriverInformation.getDriverVersions()));
        });

        // optional fields:
        FaasEnvironment faasEnvironment =  getFaasEnvironment();
        String agent = AgentEnvironment.getAgent();
        ClientMetadata.ContainerRuntime containerRuntime = ClientMetadata.ContainerRuntime.determineExecutionContainer();
        ClientMetadata.Orchestrator orchestrator = ClientMetadata.Orchestrator.determineExecutionOrchestrator();

        tryWithLimit(clientMetadata, d -> putAtPath(d, "platform", INITIAL_DRIVER_INFORMATION.getDriverPlatform()));
        tryWithLimit(clientMetadata, d -> putAtPath(d, "platform", listToString(mongoDriverInformation.getDriverPlatforms())));
        tryWithLimit(clientMetadata, d -> putAtPath(d, "os.name", getOperatingSystemName()));
        tryWithLimit(clientMetadata, d -> putAtPath(d, "os.architecture", getProperty("os.arch", "unknown")));
        tryWithLimit(clientMetadata, d -> putAtPath(d, "os.version", getProperty("os.version", "unknown")));

        tryWithLimit(clientMetadata, d -> putAtPath(d, "env.name", faasEnvironment.getName()));
        tryWithLimit(clientMetadata, d -> putAtPath(d, "env.agent", agent));
        tryWithLimit(clientMetadata, d -> putAtPath(d, "env.timeout_sec", faasEnvironment.getTimeoutSec()));
        tryWithLimit(clientMetadata, d -> putAtPath(d, "env.memory_mb", faasEnvironment.getMemoryMb()));
        tryWithLimit(clientMetadata, d -> putAtPath(d, "env.region", faasEnvironment.getRegion()));

        tryWithLimit(clientMetadata, d -> putAtPath(d, "env.container.runtime", containerRuntime.getName()));
        tryWithLimit(clientMetadata, d -> putAtPath(d, "env.container.orchestrator", orchestrator.getName()));
        return clientMetadata;
    }

    private static void putAtPath(final BsonDocument d, final String path, @Nullable final String value) {
        if (value == null) {
            return;
        }
        putAtPath(d, path, new BsonString(value));
    }

    private static void putAtPath(final BsonDocument d, final String path, @Nullable final Integer value) {
        if (value == null) {
            return;
        }
        putAtPath(d, path, new BsonInt32(value));
    }

    /**
     * Assumes valid documents (or not set) on path. No-op if value is null.
     */
    private static void putAtPath(final BsonDocument d, final String path, @Nullable final BsonValue value) {
        if (value == null) {
            return;
        }
        String[] split = path.split("\\.", 2);
        String first = split[0];
        if (split.length == 1) {
            d.append(first, value);
        } else {
            BsonDocument child;
            if (d.containsKey(first)) {
                child = d.getDocument(first);
            } else {
                child = new BsonDocument();
                d.append(first, child);
            }
            String rest = split[1];
            putAtPath(child, rest, value);
        }
    }

    private static void tryWithLimit(final BsonDocument document, final Consumer<BsonDocument> modifier) {
        try {
            BsonDocument temp = document.clone();
            modifier.accept(temp);
            if (!clientMetadataDocumentTooLarge(temp)) {
                modifier.accept(document);
            }
        } catch (Exception e) {
            // do nothing. This could be a SecurityException, or any other issue while building the document
        }
    }

    static boolean clientMetadataDocumentTooLarge(final BsonDocument document) {
        BasicOutputBuffer buffer = new BasicOutputBuffer(MAXIMUM_CLIENT_METADATA_ENCODED_SIZE);
        new BsonDocumentCodec().encode(new BsonBinaryWriter(buffer), document, EncoderContext.builder().build());
        return buffer.getPosition() > MAXIMUM_CLIENT_METADATA_ENCODED_SIZE;
    }

    private enum ContainerRuntime {
        DOCKER("docker") {
            @Override
            boolean isCurrentRuntimeContainer() {
                try {
                    return Files.exists(get(File.separator + ".dockerenv"));
                } catch (Exception e) {
                    return false;
                    // NOOP. This could be a SecurityException.
                }
            }
        },
        UNKNOWN(null);

        @Nullable
        private final String name;

        ContainerRuntime(@Nullable final String name) {
            this.name = name;
        }

        @Nullable
        public String getName() {
            return name;
        }

        boolean isCurrentRuntimeContainer() {
            return false;
        }

        static ClientMetadata.ContainerRuntime determineExecutionContainer() {
            for (ClientMetadata.ContainerRuntime allegedContainer : ClientMetadata.ContainerRuntime.values()) {
                if (allegedContainer.isCurrentRuntimeContainer()) {
                    return allegedContainer;
                }
            }
            return UNKNOWN;
        }
    }

    private enum Orchestrator {
        K8S("kubernetes") {
            @Override
            boolean isCurrentOrchestrator() {
                return FaasEnvironment.getEnv("KUBERNETES_SERVICE_HOST") != null;
            }
        },
        UNKNOWN(null);

        @Nullable
        private final String name;

        Orchestrator(@Nullable final String name) {
            this.name = name;
        }

        @Nullable
        public String getName() {
            return name;
        }

        boolean isCurrentOrchestrator() {
            return false;
        }

        static ClientMetadata.Orchestrator determineExecutionOrchestrator() {
            for (ClientMetadata.Orchestrator alledgedOrchestrator : ClientMetadata.Orchestrator.values()) {
                if (alledgedOrchestrator.isCurrentOrchestrator()) {
                    return alledgedOrchestrator;
                }
            }
            return UNKNOWN;
        }
    }

    private static String listToString(final List<String> listOfStrings) {
        StringBuilder stringBuilder = new StringBuilder();
        int i = 0;
        for (String val : listOfStrings) {
            if (i > 0) {
                stringBuilder.append(SEPARATOR);
            }
            stringBuilder.append(val);
            i++;
        }
        return stringBuilder.toString();
    }

    @VisibleForTesting(otherwise = VisibleForTesting.AccessModifier.PRIVATE)
    public static String getOperatingSystemType(final String operatingSystemName) {
        if (nameStartsWith(operatingSystemName, "linux")) {
            return "Linux";
        } else if (nameStartsWith(operatingSystemName, "mac")) {
            return "Darwin";
        } else if (nameStartsWith(operatingSystemName, "windows")) {
            return  "Windows";
        } else if (nameStartsWith(operatingSystemName, "hp-ux", "aix", "irix", "solaris", "sunos")) {
            return "Unix";
        } else {
            return "unknown";
        }
    }

    private static String getOperatingSystemName() {
        return getProperty("os.name", "unknown");
    }

    private static boolean nameStartsWith(final String name, final String... prefixes) {
        for (String prefix : prefixes) {
            if (name.toLowerCase().startsWith(prefix.toLowerCase())) {
                return true;
            }
        }
        return false;
    }

}
