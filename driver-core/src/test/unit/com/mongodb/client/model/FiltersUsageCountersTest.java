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

import com.mongodb.MongoClientSettings;
import com.mongodb.internal.telemetry.TelemetryStore;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.Document;
import org.bson.codecs.configuration.CodecRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static com.mongodb.client.model.Filters.and;
import static com.mongodb.client.model.Filters.elemMatch;
import static com.mongodb.client.model.Filters.empty;
import static com.mongodb.client.model.Filters.eq;
import static com.mongodb.client.model.Filters.lt;
import static com.mongodb.client.model.Filters.nor;
import static com.mongodb.client.model.Filters.not;
import static com.mongodb.client.model.Filters.or;
import static com.mongodb.client.model.Filters.where;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

/**
 * The render-time classification of the filter nodes. Every inner class of Filters counts itself once per render. The combinator loops
 * classify raw children. A raw root never enters a Filters class and counts nothing. A render outside a query execution counts too. The
 * design accepts this noise.
 */
public class FiltersUsageCountersTest {

    private static final CodecRegistry CODEC_REGISTRY = MongoClientSettings.getDefaultCodecRegistry();

    @BeforeEach
    @AfterEach
    public void clearStore() {
        TelemetryStore.drain();
    }

    @Test
    public void aLeafRenderCountsOneQueryBuildersUse() {
        eq("x", 1).toBsonDocument(Object.class, CODEC_REGISTRY);
        assertEquals(1L, TelemetryStore.drain().get("queryBuilders"));
    }

    @Test
    public void aCombinatorRenderCountsItselfAndItsChildren() {
        or(eq("x", 1)).toBsonDocument(Object.class, CODEC_REGISTRY);
        Map<String, Long> deltas = TelemetryStore.drain();
        assertEquals(2L, deltas.get("queryBuilders"));
        assertFalse(deltas.containsKey("queryRaw"));
    }

    @Test
    public void aBuilderOnlyTreeCountsOncePerNode() {
        and(eq("x", 1), lt("y", 3)).toBsonDocument(Object.class, CODEC_REGISTRY);
        assertEquals(3L, TelemetryStore.drain().get("queryBuilders"));
    }

    @Test
    public void norOfRawDocumentsCountsTwoQueryRawAndOneQueryBuilders() {
        nor(new Document("a", 1), new BsonDocument("b", new BsonInt32(1))).toBsonDocument(Object.class, CODEC_REGISTRY);
        Map<String, Long> deltas = TelemetryStore.drain();
        assertEquals(2L, deltas.get("queryRaw"));
        assertEquals(1L, deltas.get("queryBuilders"));
    }

    @Test
    public void aRawChildInsideACombinatorCountsQueryRaw() {
        and(eq("x", 1), new Document("y", 2)).toBsonDocument(Object.class, CODEC_REGISTRY);
        Map<String, Long> deltas = TelemetryStore.drain();
        assertEquals(2L, deltas.get("queryBuilders"));
        assertEquals(1L, deltas.get("queryRaw"));
    }

    @Test
    public void notAndElemMatchCountThemselvesAndClassifyTheirChild() {
        not(new Document("a", 1)).toBsonDocument(Object.class, CODEC_REGISTRY);
        elemMatch("arr", eq("x", 1)).toBsonDocument(Object.class, CODEC_REGISTRY);
        Map<String, Long> deltas = TelemetryStore.drain();
        assertEquals(3L, deltas.get("queryBuilders"));
        assertEquals(1L, deltas.get("queryRaw"));
    }

    @Test
    public void whereAndEmptyRenderAsQueryBuilders() {
        where("this.x == 1").toBsonDocument(Object.class, CODEC_REGISTRY);
        empty().toBsonDocument(Object.class, CODEC_REGISTRY);
        Map<String, Long> deltas = TelemetryStore.drain();
        assertEquals(2L, deltas.get("queryBuilders"));
        assertFalse(deltas.containsKey("queryRaw"));
    }

    @Test
    public void andOfWhereAndEqCountsThreeQueryBuildersAndNoQueryRaw() {
        and(where("this.x == 1"), eq("x", 1)).toBsonDocument(Object.class, CODEC_REGISTRY);
        Map<String, Long> deltas = TelemetryStore.drain();
        assertEquals(3L, deltas.get("queryBuilders"));
        assertFalse(deltas.containsKey("queryRaw"));
    }
}
