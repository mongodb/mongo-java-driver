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

import org.bson.BsonDocument;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class TelemetrySamplerTest {

    private final PrintStream originalOut = System.out;

    @BeforeEach
    public void clearStore() {
        TelemetryStore.drain();
    }

    @AfterEach
    public void restoreStore() {
        TelemetryStore.drain();
    }

    @Test
    public void toJsonLineWritesTheDeltasInRegistryOrder() {
        TelemetrySampler sampler = new TelemetrySampler(null, 2000);
        Map<String, Long> deltas = new LinkedHashMap<>();
        deltas.put("queryBuilders", 12L);
        deltas.put("queryRaw", 8L);
        BsonDocument parsed = BsonDocument.parse(sampler.toJsonLine(deltas));
        assertEquals("java", parsed.getString("driver").getValue());
        assertEquals(2000, parsed.getNumber("intervalMs").longValue());
        assertTrue(parsed.getString("ts").getValue().endsWith("Z"));
        BsonDocument apiUsage = parsed.getDocument("apiUsage");
        assertEquals(12, apiUsage.getNumber("queryBuilders").longValue());
        assertEquals(8, apiUsage.getNumber("queryRaw").longValue());
    }

    @Test
    public void theSamplerWritesOneLinePerIntervalWithTheExactDelta() throws Exception {
        long intervalMs = 1000;
        ByteArrayOutputStream captured = new ByteArrayOutputStream();
        System.setOut(new PrintStream(captured, true, StandardCharsets.UTF_8));
        try (TelemetrySampler sampler = TelemetrySampler.start(intervalMs)) {
            runWorkload();
            Thread.sleep(intervalMs * 2 + 500);
        } finally {
            System.setOut(originalOut);
        }
        String[] lines = captured.toString(StandardCharsets.UTF_8).split(System.lineSeparator());
        assertEquals(1, lines.length);
        BsonDocument parsed = BsonDocument.parse(lines[0]);
        assertEquals("java", parsed.getString("driver").getValue());
        assertEquals(intervalMs, parsed.getNumber("intervalMs").longValue());
        BsonDocument apiUsage = parsed.getDocument("apiUsage");
        assertEquals(50, apiUsage.getNumber("queryBuilders").longValue());
        assertEquals(30, apiUsage.getNumber("queryRaw").longValue());
    }

    private static void runWorkload() {
        for (int i = 0; i < 50; i++) {
            TelemetryStore.increment(ApiCounter.QUERY_BUILDERS);
        }
        for (int i = 0; i < 30; i++) {
            TelemetryStore.increment(ApiCounter.QUERY_RAW);
        }
    }
}
