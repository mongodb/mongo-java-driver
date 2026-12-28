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

package com.mongodb.client.internal;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The no-thread property of the telemetry POC. Client construction creates no telemetry thread. Client close touches no telemetry
 * thread. The demo sampler, in the test source set of driver-core, owns the only telemetry thread.
 */
public class TelemetryNoThreadTest {

    private static List<Thread> telemetryThreads() {
        return Thread.getAllStackTraces().keySet().stream()
                .filter(thread -> thread.getName().startsWith("mongodb-telemetry"))
                .collect(Collectors.toList());
    }

    @Test
    public void clientCreationStartsNoTelemetryThread() {
        assertTrue(telemetryThreads().isEmpty());
        MongoClient client = MongoClients.create();
        try {
            assertTrue(telemetryThreads().isEmpty());
        } finally {
            client.close();
        }
        assertTrue(telemetryThreads().isEmpty());
    }
}
