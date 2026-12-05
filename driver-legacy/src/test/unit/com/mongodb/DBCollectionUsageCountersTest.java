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

package com.mongodb;

import com.mongodb.internal.telemetry.TelemetryStore;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

public class DBCollectionUsageCountersTest {

    /**
     * The client connects lazily. The initialize methods build the bulk operation without server access. The test needs no running
     * server.
     */
    @Test
    public void initializeOrderedAndUnorderedBulkOperationCountOneUseEach() {
        TelemetryStore.drain();
        try (MongoClient client = new MongoClient(new ServerAddress("localhost", 27017))) {
            DBCollection collection = client.getDB("telemetryPoc").getCollection("coll");
            assertNotNull(collection.initializeOrderedBulkOperation());
            assertNotNull(collection.initializeUnorderedBulkOperation());
        }
        assertEquals(2L, TelemetryStore.drain().get("bulkWriteLegacy"));
    }
}
