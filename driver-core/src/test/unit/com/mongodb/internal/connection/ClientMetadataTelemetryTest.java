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
import com.mongodb.internal.client.DriverInformation;
import com.mongodb.internal.telemetry.TelemetrySamplerDemoBackgroundJob;
import com.mongodb.internal.telemetry.TelemetryStore;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class ClientMetadataTelemetryTest {

    private static ClientMetadata metadataOf(final TelemetryStore store) {
        return new ClientMetadata(null, MongoDriverInformation.builder().build(), store);
    }

    @Test
    public void twoClientsDoNotShareLatches() {
        TelemetryStore storeA = TelemetryStore.create();
        TelemetryStore storeB = TelemetryStore.create();
        ClientMetadata metadataA = metadataOf(storeA);
        ClientMetadata metadataB = metadataOf(storeB);

        storeA.changeStreamsFeature().used();

        assertTrue(TelemetrySamplerDemoBackgroundJob.latchedLabels(metadataA).contains("changeStreams"));
        assertTrue(TelemetrySamplerDemoBackgroundJob.latchedLabels(metadataB).isEmpty());
    }

    @Test
    public void duplicateLabelIsSkippedAndSharesTheLatch() {
        TelemetryStore store = TelemetryStore.create();
        ClientMetadata metadata = metadataOf(store);
        int initialSize = metadata.readDriverInformationList(List::size);

        MongoDriverInformation first = MongoDriverInformation.builder().driverName("spring").driverVersion("1.0").build();
        first.register("custom");
        assertTrue(metadata.append(first));

        MongoDriverInformation second = MongoDriverInformation.builder().driverName("spring").driverVersion("1.0").build();
        FeatureHandle duplicate = second.register("custom");
        // The value is already present, so the append adds no entry. The duplicate label adds no handle to the merged entry.
        assertFalse(metadata.append(second));
        assertEquals(initialSize + 1, (int) metadata.readDriverInformationList(List::size));

        int springHandles = metadata.readDriverInformationList(list -> {
            for (DriverInformation entry : list) {
                if ("spring".equals(entry.getDriverName())) {
                    return entry.getTelemetryHandles().size();
                }
            }
            return -1;
        });
        assertEquals(1, springHandles);

        // The duplicate shares the latch of the store, so its use reports the label of this client.
        duplicate.used();
        assertTrue(TelemetrySamplerDemoBackgroundJob.latchedLabels(metadata).contains("custom"));
    }

    @Test
    public void aNewEntryWithAKnownLabelSkipsTheHandleAndSharesTheLatch() {
        TelemetryStore store = TelemetryStore.create();
        ClientMetadata metadata = metadataOf(store);
        int initialSize = metadata.readDriverInformationList(List::size);

        MongoDriverInformation component = MongoDriverInformation.builder().driverName("component").driverVersion("1.0").build();
        FeatureHandle duplicate = component.register("changeStreams");
        // The value is new, so the append adds an entry. The label is known, so the entry of the client has no handle for it.
        assertTrue(metadata.append(component));
        assertEquals(initialSize + 1, (int) metadata.readDriverInformationList(List::size));
        int componentHandles = metadata.readDriverInformationList(list -> {
            for (DriverInformation entry : list) {
                if ("component".equals(entry.getDriverName())) {
                    return entry.getTelemetryHandles().size();
                }
            }
            return -1;
        });
        assertEquals(0, componentHandles);

        // The use of the duplicate marks the label of the client, and the handle of the store reads the same latch.
        duplicate.used();
        assertTrue(TelemetrySamplerDemoBackgroundJob.latchedLabels(metadata).contains("changeStreams"));
        assertEquals(List.of("changeStreams"), TelemetrySamplerDemoBackgroundJob.latchedLabels(metadata));
    }

    @Test
    public void theNoneStoreGivesNoOpHandles() {
        ClientMetadata metadata = metadataOf(TelemetryStore.NONE);
        TelemetryStore.NONE.changeStreamsFeature().used();
        TelemetryStore.NONE.coreTxnFeature().used();
        TelemetryStore.NONE.convTxnFeature().used();
        assertTrue(TelemetrySamplerDemoBackgroundJob.latchedLabels(metadata).isEmpty());
    }
}
