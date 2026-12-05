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

import com.mongodb.internal.thread.DaemonThreadFactory;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * The sampler of the telemetry POC. The sampler drains {@link TelemetryStore} and reads {@link TelemetryFeatures} on a fixed
 * interval. It writes one JSON line to {@code System.out} when at least one counter is non-zero or at least one label is latched.
 * The line imitates a delivery channel.
 * <p>
 * The line format is:
 * {@code {"driver":"java","ts":"<iso8601>","intervalMs":<n>,"features":["gridfs",...],"apiUsage":{"queryBuilders":12,...}}}
 * The features key is omitted when no label is latched.
 * <p>
 * This class is not part of the public API and may be removed or changed at any time.
 */
public final class TelemetrySampler implements AutoCloseable {

    private final ScheduledExecutorService executor;
    private final long intervalMs;

    /**
     * Starts a sampler that samples on the given interval. The sampler runs on one daemon thread.
     *
     * @param intervalMs the sample interval in milliseconds
     * @return the sampler
     */
    public static TelemetrySampler start(final long intervalMs) {
        ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor(new DaemonThreadFactory("mongodb-telemetry-poc"));
        TelemetrySampler sampler = new TelemetrySampler(executor, intervalMs);
        executor.scheduleAtFixedRate(sampler::sample, intervalMs, intervalMs, TimeUnit.MILLISECONDS);
        return sampler;
    }

    TelemetrySampler(final ScheduledExecutorService executor, final long intervalMs) {
        this.executor = executor;
        this.intervalMs = intervalMs;
    }

    /**
     * Drains the store, reads the latched labels, and writes one JSON line. The labels ship in every window: delivery is
     * resend-always. The method omits the line when every counter is zero and no label is latched. The method never throws.
     */
    void sample() {
        try {
            List<String> features = TelemetryFeatures.latchedLabels();
            Map<String, Long> deltas = TelemetryStore.drain();
            if (!deltas.isEmpty() || !features.isEmpty()) {
                System.out.println(toJsonLine(features, deltas));
            }
        } catch (final Throwable t) {
            // The sampler must not throw. The scheduled task stops on an uncaught exception.
        }
    }

    String toJsonLine(final List<String> features, final Map<String, Long> deltas) {
        StringBuilder json = new StringBuilder("{\"driver\":\"java\",\"ts\":\"")
                .append(Instant.now().truncatedTo(ChronoUnit.SECONDS))
                .append("\",\"intervalMs\":")
                .append(intervalMs);
        if (!features.isEmpty()) {
            json.append(",\"features\":[");
            boolean first = true;
            for (String feature : features) {
                if (!first) {
                    json.append(',');
                }
                first = false;
                json.append('"').append(feature).append('"');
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
    }
}
