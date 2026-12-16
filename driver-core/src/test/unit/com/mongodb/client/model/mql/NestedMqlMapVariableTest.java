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

package com.mongodb.client.model.mql;

import org.bson.BsonDocument;
import org.bson.BsonValue;
import org.bson.codecs.BsonValueCodecProvider;
import org.bson.codecs.configuration.CodecRegistry;
import org.junit.jupiter.api.Test;

import static com.mongodb.client.model.mql.MqlValues.ofIntegerArray;
import static com.mongodb.client.model.mql.MqlValues.ofArray;
import static org.bson.codecs.configuration.CodecRegistries.fromProviders;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

/**
 * JAVA-4886: nested {@code map}/{@code filter} variables must not all be {@code $$this}.
 */
class NestedMqlMapVariableTest {
    private static final CodecRegistry CODEC_REGISTRY = fromProviders(new BsonValueCodecProvider());

    @Test
    void nestedMapRefersToTheOuterArrayNotTheInnerElement() {
        MqlArray<MqlArray<MqlInteger>> rows = ofArray(ofIntegerArray(1, 2), ofIntegerArray(3, 4));
        // Each row should be replaced by an array of that row's sum (one sum per cell).
        // Before the fix every lambda variable was $$this, so the inner map's element shadowed the row
        // and the sum was taken over the cell instead of the row.
        MqlValue expression = rows.map(row -> row.map(cell -> row.sum(value -> value)));

        BsonDocument outer = toBson(expression).asDocument().getDocument("$map");
        String outerVar = "$$" + outer.getString("as").getValue();
        BsonDocument middle = outer.getDocument("in").asDocument().getDocument("$map");
        assertEquals(outerVar, middle.getString("input").getValue());
        assertNotEquals(outer.getString("as").getValue(), middle.getString("as").getValue());

        BsonDocument sumOverRow = middle.getDocument("in").asDocument().getDocument("$reduce")
                .getDocument("input").asDocument().getDocument("$map");
        assertEquals(outerVar, sumOverRow.getString("input").getValue());
        assertNotEquals(middle.getString("as").getValue(), sumOverRow.getString("as").getValue());
    }

    @Test
    void nestedFilterRefersToTheOuterVariable() {
        MqlValue expression = ofIntegerArray(1, 2, 3)
                .map(outer -> ofIntegerArray(1).filter(inner -> inner.eq(outer)));

        BsonDocument outer = toBson(expression).asDocument().getDocument("$map");
        String outerVar = "$$" + outer.getString("as").getValue();
        BsonDocument filter = outer.getDocument("in").asDocument().getDocument("$filter");
        assertNotEquals(outer.getString("as").getValue(), filter.getString("as").getValue());
        assertEquals(outerVar, filter.getDocument("cond").getArray("$eq").get(1).asString().getValue());
    }

    @Test
    void renderingTwiceProducesTheSameVariables() {
        MqlArray<MqlArray<MqlInteger>> rows = ofArray(ofIntegerArray(1, 2), ofIntegerArray(3, 4));
        MqlExpression<?> expression = (MqlExpression<?>) rows.map(row -> row.map(cell -> row));
        assertEquals(expression.toBsonValue(CODEC_REGISTRY), expression.toBsonValue(CODEC_REGISTRY));
    }

    private static BsonValue toBson(final MqlValue expression) {
        return ((MqlExpression<?>) expression).toBsonValue(CODEC_REGISTRY);
    }
}
