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

package com.mongodb.client.model;

import com.mongodb.internal.telemetry.TelemetryStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

public class FiltersUsageCountersTest {

    @BeforeEach
    @AfterEach
    public void clearStore() {
        TelemetryStore.drain();
    }

    @Test
    public void oneHelperCallCountsOneUse() {
        assertNotNull(Filters.eq("x", 1));
        assertEquals(1L, TelemetryStore.drain().get("queryBuilders"));
    }

    @Test
    public void aDelegatingOverloadCountsOneUse() {
        assertNotNull(Filters.eq(1));
        assertNotNull(Filters.and(Filters.eq("x", 1)));
        assertNotNull(Filters.or());
        assertNotNull(Filters.exists("x"));
        assertNotNull(Filters.text("search"));
        assertNotNull(Filters.in("x", 1, 2));
        assertNotNull(Filters.nin("x", 1, 2));
        assertNotNull(Filters.all("x", 1, 2));
        assertNotNull(Filters.regex("x", "pattern"));
        // 9 delegating calls count 9 uses. The nested eq("x", 1) counts 1 more.
        Map<String, Long> deltas = TelemetryStore.drain();
        assertEquals(10L, deltas.get("queryBuilders"));
    }

    @Test
    public void nestedHelperCallsCountEveryUse() {
        assertNotNull(Filters.and(Filters.eq("x", 1), Filters.lt("y", 3)));
        Map<String, Long> deltas = TelemetryStore.drain();
        assertEquals(3L, deltas.get("queryBuilders"));
    }
}
