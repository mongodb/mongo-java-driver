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

package com.mongodb.internal.operation;

import com.mongodb.MongoClientSettings;
import com.mongodb.internal.IgnorableRequestContext;
import com.mongodb.internal.TimeoutContext;
import com.mongodb.internal.TimeoutSettings;
import com.mongodb.internal.connection.NoOpSessionContext;
import com.mongodb.internal.connection.OperationContext;
import org.bson.Document;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

class CommandBatchCursorTest {
    private static final Duration TIMEOUT = Duration.ofMillis(3_000);
    private OperationContext operationContext;
    private TimeoutContext timeoutContext;
    private Cursor<Document> cursor;

    @BeforeEach
    void setUp() {
        cursor = mock(Cursor.class);
        MongoClientSettings.Builder builder = MongoClientSettings.builder();
        timeoutContext = spy(new TimeoutContext(TimeoutSettings.create(
                builder.build())));
        operationContext = spy(new OperationContext(
                IgnorableRequestContext.INSTANCE,
                NoOpSessionContext.INSTANCE,
                timeoutContext,
                null));
    }

    private CommandBatchCursor<Document> createBatchCursor(final long maxTimeMS) {
        return new CommandBatchCursor<>(
                maxTimeMS,
                operationContext,
                cursor);
    }

    @Test
    @SuppressWarnings("try")
    void nextShouldUseTimeoutContextWithMaxTimeOverride() {
        //given
        long maxTimeMS = 10;
        com.mongodb.assertions.Assertions.assertTrue(maxTimeMS < TIMEOUT.toMillis());

        try (CommandBatchCursor<Document> commandBatchCursor = createBatchCursor(maxTimeMS)) {

            //when
            commandBatchCursor.next();

            // then verify that the `maxTimeMS` override was applied
            ArgumentCaptor<OperationContext> operationContextArgumentCaptor = ArgumentCaptor.forClass(OperationContext.class);
            verify(cursor).next(operationContextArgumentCaptor.capture());
            OperationContext operationContextForNext = operationContextArgumentCaptor.getValue();
            operationContextForNext.getTimeoutContext()
                    .runMaxTimeMS(remainingMillis -> assertEquals(maxTimeMS, remainingMillis, "MaxTieMs override not applied"));
        }
    }

    @Test
    @SuppressWarnings("try")
    void tryNextShouldUseTimeoutContextWithMaxTimeOverride() {
        //given
        long maxTimeMS = 10;
        com.mongodb.assertions.Assertions.assertTrue(maxTimeMS < TIMEOUT.toMillis());

        try (CommandBatchCursor<Document> commandBatchCursor = createBatchCursor(maxTimeMS)) {

            //when
            commandBatchCursor.tryNext();

            // then verify that the `maxTimeMS` override was applied
            ArgumentCaptor<OperationContext> operationContextArgumentCaptor = ArgumentCaptor.forClass(OperationContext.class);
            verify(cursor).tryNext(operationContextArgumentCaptor.capture());
            OperationContext operationContextForNext = operationContextArgumentCaptor.getValue();
            operationContextForNext.getTimeoutContext()
                    .runMaxTimeMS(remainingMillis -> assertEquals(maxTimeMS, remainingMillis, "MaxTieMs override not applied"));
        }
    }
}
