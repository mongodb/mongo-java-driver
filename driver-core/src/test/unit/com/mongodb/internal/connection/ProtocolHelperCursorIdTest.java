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

import org.junit.jupiter.api.Test;

import static com.mongodb.internal.connection.MessageHelper.buildSuccessfulReply;
import static com.mongodb.internal.connection.ProtocolHelper.getCursorId;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Verifies {@link ProtocolHelper#getCursorId}, which reads the cursor id a reply returns for tracing.
 */
class ProtocolHelperCursorIdTest {

    @Test
    void returnsTheInt64CursorId() {
        assertEquals(42L, cursorId("{ok: 1, cursor: {firstBatch: [{_id: 1}], id: {$numberLong: '42'}, ns: 'db.coll'}}"));
    }

    @Test
    void returnsZeroWhenTheReplyHasNoCursor() {
        assertEquals(0L, cursorId("{ok: 1, n: 1}"));
    }

    @Test
    void returnsZeroWhenTheCursorHasNoId() {
        assertEquals(0L, cursorId("{ok: 1, cursor: {firstBatch: [], ns: 'db.coll'}}"));
    }

    @Test
    void returnsZeroWhenTheCursorIdIsNotAnInt64() {
        assertEquals(0L, cursorId("{ok: 1, cursor: {firstBatch: [], id: 42, ns: 'db.coll'}}"));
    }

    @Test
    void returnsZeroForAnExhaustedCursor() {
        assertEquals(0L, cursorId("{ok: 1, cursor: {nextBatch: [], id: {$numberLong: '0'}, ns: 'db.coll'}}"));
    }

    private static long cursorId(final String replyJson) {
        try (ResponseBuffers responseBuffers = buildSuccessfulReply(replyJson)) {
            return getCursorId(responseBuffers);
        }
    }
}
