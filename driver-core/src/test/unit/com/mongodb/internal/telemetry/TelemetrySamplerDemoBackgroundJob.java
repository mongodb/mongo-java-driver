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
import com.mongodb.internal.client.DriverInformation;
import com.mongodb.internal.connection.ClientMetadata;
import com.mongodb.internal.thread.DaemonThreadFactory;

import java.io.PrintStream;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * The demo sampler of the telemetry POC. The sampler lives in the test source set. The production jar carries no sampler, no executor,
 * and no {@code System.out} write. The driver creates no thread and holds no sampler state.
 * <p>
 * One sampler drains one {@link TelemetryStore}. A demo that shows two clients creates two samplers. The sampler runs one task on a
 * fixed interval. The task reads the latched labels and the counter deltas of its store and writes one JSON line to the output stream
 * when the store holds at least one non-zero counter or one latched label. The line imitates a delivery channel.
 * <p>
 * The line format is:
 * {@code {"driver":"java","ts":"<iso8601>","intervalMs":<n>,"features":[{"label":"gridfs","driverName":"mongo-java-driver","driverVersion":"5.7.0"},...],"apiUsage":{"queryBuilders":12,...}}}
 * Each feature carries the driver name and the driver version of the info object that lists it. The array is sorted by label, then name,
 * then version. The features key is omitted when no label is latched.
 * <p>
 * This class is not part of the public API and may be removed or changed at any time.
 */
public final class TelemetrySamplerDemoBackgroundJob implements AutoCloseable {

    /**
     * The system property that sets the sample interval in milliseconds. The default is 3600000.
     */
    public static final String INTERVAL_PROPERTY = "mongodb.telemetryPoc.intervalMs";

    /**
     * The default sample interval: one hour.
     */
    public static final long DEFAULT_INTERVAL_MS = 3600000L;

    private final TelemetryStore store;
    private final ClientMetadata metadata;
    private final long intervalMs;
    private final PrintStream out;
    private final ScheduledExecutorService executor;

    /**
     * Creates a sampler for one store and one client metadata, and schedules the task at a fixed rate. The sampler runs on one daemon
     * thread.
     *
     * @param intervalMs the sample interval in milliseconds
     * @param out the stream that receives the JSON lines
     * @param store the store to drain
     * @param metadata the client metadata whose captured info objects carry the labels
     */
    public TelemetrySamplerDemoBackgroundJob(final long intervalMs, final PrintStream out, final TelemetryStore store,
                                             final ClientMetadata metadata) {
        this.store = store;
        this.metadata = metadata;
        this.intervalMs = intervalMs;
        this.out = out;
        executor = Executors.newSingleThreadScheduledExecutor(new DaemonThreadFactory("mongodb-telemetry-poc"));
        executor.scheduleAtFixedRate(this::sampleOnce, intervalMs, intervalMs, TimeUnit.MILLISECONDS);
    }

    /**
     * Starts a sampler for one store and one client metadata. The interval comes from {@link #INTERVAL_PROPERTY}. The demo uses this
     * method. Tests use the constructor with an explicit interval.
     *
     * @param out the stream that receives the JSON lines
     * @param store the store to drain
     * @param metadata the client metadata whose captured info objects carry the labels
     * @return the sampler
     */
    public static TelemetrySamplerDemoBackgroundJob start(final PrintStream out, final TelemetryStore store, final ClientMetadata metadata) {
        return new TelemetrySamplerDemoBackgroundJob(intervalFromProperty(), out, store, metadata);
    }

    /**
     * Reads the sample interval from {@link #INTERVAL_PROPERTY}.
     *
     * @return the interval in milliseconds
     */
    public static long intervalFromProperty() {
        try {
            return Long.parseLong(System.getProperty(INTERVAL_PROPERTY, String.valueOf(DEFAULT_INTERVAL_MS)));
        } catch (final NumberFormatException e) {
            return DEFAULT_INTERVAL_MS;
        }
    }

    /**
     * Runs one tick. The tick reads the latched labels, then drains the counters, and writes one line when either result is not empty.
     * The method never throws: a scheduled task stops on an uncaught exception.
     */
    void sampleOnce() {
        try {
            // The visitor returns before the drain. No lock is held at the print.
            Set<FeatureEntry> features = latchedEntries(metadata);
            Map<String, Long> deltas = store.drain();
            if (!features.isEmpty() || !deltas.isEmpty()) {
                out.println(toJsonLine(intervalMs, features, deltas));
            }
        } catch (final Throwable t) {
            // The sampler must not throw. The scheduled task stops on an uncaught exception.
        }
    }

    /**
     * Collects the latched entries of the info objects that the given client metadata captured, deduped and sorted.
     *
     * @param metadata the client metadata to inspect
     * @return the latched entries, deduped and sorted
     */
    static Set<FeatureEntry> latchedEntries(final ClientMetadata metadata) {
        Set<FeatureEntry> entries = new TreeSet<>();
        try {
            metadata.readDriverInformationList(entries1 -> {
                for (DriverInformation entry : entries1) {
                    collectLatched(entry, entries);
                }
                return null;
            });
        } catch (final Throwable t) {
            // A broken label store must not break the sampler.
            return new TreeSet<>();
        }
        return entries;
    }

    /**
     * Gets the label of every latched entry of the info objects that the given client metadata captured, deduped and sorted. Tests
     * outside the package use this method.
     *
     * @param metadata the client metadata to inspect
     * @return the latched labels
     */
    public static List<String> latchedLabels(final ClientMetadata metadata) {
        Set<String> labels = new TreeSet<>();
        for (FeatureEntry entry : latchedEntries(metadata)) {
            labels.add(entry.getLabel());
        }
        return new ArrayList<>(labels);
    }

    private static void collectLatched(final DriverInformation entry, final Set<FeatureEntry> entries) {
        // The cast is unconditional. DriverFeatureHandle is the only implementation of FeatureHandle: the builder creates every
        // handle, and user code cannot obtain an implementation class that is not DriverFeatureHandle.
        for (FeatureHandle handle : entry.getTelemetryHandles()) {
            DriverFeatureHandle driverHandle = (DriverFeatureHandle) handle;
            if (driverHandle.usedFlag()) {
                entries.add(new FeatureEntry(driverHandle.getLabel(), entry.getDriverName(), entry.getDriverVersion()));
            }
        }
    }

    /**
     * Builds one JSON line for one client store. The labels ship in every window: delivery is resend-always. The line carries no client
     * name. The demo operator knows which client a sampler belongs to, because the demo created one sampler per store.
     *
     * @param features the latched entries of the store
     * @param deltas the non-zero deltas of the store
     * @return the JSON line
     */
    static String toJsonLine(final long intervalMs, final Collection<FeatureEntry> features,
            final Map<String, Long> deltas) {
        StringBuilder json = new StringBuilder("{\"driver\":\"java\",\"ts\":\"")
                .append(Instant.now().truncatedTo(ChronoUnit.SECONDS))
                .append("\",\"intervalMs\":")
                .append(intervalMs);
        if (!features.isEmpty()) {
            json.append(",\"features\":[");
            boolean first = true;
            for (FeatureEntry feature : features) {
                if (!first) {
                    json.append(',');
                }
                first = false;
                json.append("{\"label\":\"").append(feature.getLabel())
                        .append("\",\"driverName\":\"").append(feature.getDriverName())
                        .append("\",\"driverVersion\":\"").append(feature.getDriverVersion())
                        .append("\"}");
            }
            json.append(']');
        }
        json.append(",\"apiUsage\":{");
        boolean first = true;
        for (Map.Entry<String, Long> entry : deltas.entrySet()) {
            if (!first) {
                json.append(',');
            }
            first = false;
            json.append('"').append(entry.getKey()).append("\":").append(entry.getValue());
        }
        return json.append("}}").toString();
    }

    /**
     * Stops the sampler. The store keeps the counters. The counters wait for the next drain. The labels keep their latches.
     */
    @Override
    public void close() {
        executor.shutdownNow();
        try {
            // The close is deterministic: the thread is gone when the close returns.
            executor.awaitTermination(30, TimeUnit.SECONDS);
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
