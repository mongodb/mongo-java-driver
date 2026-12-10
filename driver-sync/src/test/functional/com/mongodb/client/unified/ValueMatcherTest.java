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

package com.mongodb.client.unified;

import org.bson.BsonArray;
import org.bson.BsonDocument;
import org.bson.BsonDouble;
import org.bson.BsonInt32;
import org.bson.BsonInt64;
import org.junit.jupiter.api.Test;

import static java.util.Collections.singletonList;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;

class ValueMatcherTest {
    private final ValueMatcher valueMatcher = new ValueMatcher(new Entities(), new AssertionContext());

    @Test
    void gteMatchesATopLevelValue() {
        BsonDocument expected = BsonDocument.parse("{$$gte: 1}");
        assertDoesNotThrow(() -> valueMatcher.assertValuesMatch(expected, new BsonInt64(1)));
        assertDoesNotThrow(() -> valueMatcher.assertValuesMatch(expected, new BsonDouble(1.1)));
        assertThrows(AssertionError.class, () -> valueMatcher.assertValuesMatch(expected, new BsonInt32(0)));
    }

    @Test
    void gteMatchesAnArrayElement() {
        BsonArray expected = new BsonArray(singletonList(BsonDocument.parse("{$$gte: 2}")));
        assertDoesNotThrow(() -> valueMatcher.assertValuesMatch(expected, new BsonArray(singletonList(new BsonInt32(3)))));
        assertThrows(AssertionError.class,
                () -> valueMatcher.assertValuesMatch(expected, new BsonArray(singletonList(new BsonDouble(1.9)))));
    }
}
