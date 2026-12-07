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

import com.mongodb.MongoNamespace;
import com.mongodb.async.FutureResultCallback;
import com.mongodb.connection.AsyncCompletionHandler;
import com.mongodb.event.CommandListener;
import com.mongodb.event.CommandSucceededEvent;
import com.mongodb.internal.IgnorableRequestContext;
import com.mongodb.internal.TimeoutContext;
import com.mongodb.internal.TimeoutSettings;
import com.mongodb.internal.connection.MessageSequences.EmptyMessageSequences;
import com.mongodb.internal.observability.micrometer.Span;
import com.mongodb.internal.observability.micrometer.SpanScope;
import com.mongodb.internal.observability.micrometer.TraceContext;
import com.mongodb.internal.observability.micrometer.TracingManager;
import com.mongodb.internal.thread.AsyncClientExecutor;
import com.mongodb.internal.validator.NoOpFieldNameValidator;
import com.mongodb.lang.Nullable;
import com.mongodb.observability.micrometer.MongodbObservationContext;
import org.bson.BsonArray;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonString;
import org.bson.ByteBuf;
import org.bson.codecs.BsonDocumentCodec;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static com.mongodb.ReadPreference.primary;
import static com.mongodb.connection.ClusterConnectionMode.SINGLE;
import static com.mongodb.internal.connection.InternalStreamConnectionTestHelper.createOpenConnection;
import static com.mongodb.internal.mockito.MongoMockito.mock;
import static com.mongodb.internal.operation.ServerVersionHelper.LATEST_WIRE_VERSION;
import static java.util.Collections.singletonList;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

/**
 * Tests for JAVA-6369: command tracing cleanup on the one-way path when a {@link CommandListener} throws.
 *
 * <p>For a one-way command (no reply expected, e.g. an unacknowledged {@code w:0} insert), {@link InternalStreamConnection}
 * dispatches the {@code commandSucceeded} event before it closes the tracing scope and ends the command span. When the
 * listener throws an {@link Error} (which {@code ProtocolHelper} does not swallow), the error still propagates, but the
 * tracing cleanup runs in a {@code finally}: on the sync path the scope is closed and the span ended, and on the async
 * path the callback is completed successfully (the write did succeed), which runs the tracing callback that ends the span.
 * The span is not marked as errored, because only the application's listener failed.
 * The same post-completion guard must not leave the async operation incomplete when ending the span itself throws.
 */
class InternalStreamConnectionOneWayListenerThrowsTest {

    private static final String TRACEPARENT = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";

    /**
     * Expected: when the listener throws from {@code commandSucceeded} on the sync one-way path, the error
     * propagates and the tracing scope is still closed and the span still ended exactly once.
     */
    @Test
    void syncOneWayCommandCleansUpTracingWhenListenerThrows() {
        // TestStream writes succeed and reads are never expected for a one-way command.
        TestStream stream = new TestStream() {
        };
        InternalStreamConnection connection = createOpenConnection(stream, new ThrowingOnSucceededListener());
        RecordingSpan span = new RecordingSpan();

        AssertionError thrown = assertThrows(AssertionError.class, () -> connection.sendAndReceive(
                createUnacknowledgedInsertCommand(), new BsonDocumentCodec(), createTracedOperationContext(span)));
        assertEquals("listener failed", thrown.getMessage());

        assertAll(
                () -> assertEquals(span.openScopeCount.get(), span.closeScopeCount.get(),
                        "scope must be closed even if the listener throws: opened " + span.openScopeCount.get()
                                + " scope(s) but closed " + span.closeScopeCount.get()
                                + ", so the span scope leaks on the calling thread"),
                () -> assertEquals(1, span.endCount.get(),
                        "span must be ended exactly once even if the listener throws: end() was called "
                                + span.endCount.get() + " time(s), so the span is never exported"),
                () -> assertEquals(0, span.errorCount.get(), "the write succeeded, so the span must not be marked failed"));
        connection.close();
    }

    /**
     * Expected: when the listener throws from {@code commandSucceeded} on the async one-way path, the span is
     * still ended exactly once and the user callback is completed successfully, while the error still surfaces to
     * the caller that completed the write. The per-event scope is closed by {@code TracingScopedCommandEventSender}.
     *
     * <p>The write must complete after {@code sendAndReceiveAsync} has returned, as it does with a real async stream
     * (completion on an I/O thread). If the stub completed the write inline, the error would unwind into the
     * {@code catch (Throwable)} of {@code sendAndReceiveAsyncInternal} instead of the send callback under test.
     */
    @Test
    void asyncOneWayCommandEndsSpanWhenListenerThrows() {
        AtomicReference<AsyncCompletionHandler<Void>> pendingWrite = new AtomicReference<>();
        TestStream stream = new TestStream() {
            @Override
            public void writeAsync(final List<ByteBuf> buffers, final OperationContext operationContext,
                    final AsyncCompletionHandler<Void> handler) {
                pendingWrite.set(handler);
            }
        };
        InternalStreamConnection connection = createOpenConnection(stream, new ThrowingOnSucceededListener());
        RecordingSpan span = new RecordingSpan();
        FutureResultCallback<BsonDocument> callback = new FutureResultCallback<>();

        connection.sendAndReceiveAsync(createUnacknowledgedInsertCommand(), new BsonDocumentCodec(),
                createTracedOperationContext(span), callback);
        AsyncCompletionHandler<Void> handler = pendingWrite.get();
        assertNotNull(handler, "the one-way command must have been written");

        // Complete the write as the stream's I/O thread would; the listener error surfaces to that caller.
        AssertionError thrown = assertThrows(AssertionError.class, () -> handler.completed(null));
        assertEquals("listener failed", thrown.getMessage());

        assertAll(
                () -> assertEquals(span.openScopeCount.get(), span.closeScopeCount.get(),
                        "scope must be closed even if the listener throws: opened " + span.openScopeCount.get()
                                + " scope(s) but closed " + span.closeScopeCount.get()),
                () -> assertEquals(1, span.endCount.get(),
                        "span must be ended exactly once even if the listener throws: end() was called "
                                + span.endCount.get() + " time(s) because the tracing callback never ran"
                                + " (user callback completed: " + callback.isDone() + "), so the span is never exported"),
                () -> assertEquals(0, span.errorCount.get(), "the write succeeded, so the span must not be marked failed"),
                () -> assertTrue(callback.isDone(), "the user callback must be completed even if the listener throws"),
                () -> assertNull(callback.get(0, TimeUnit.SECONDS), "the user callback must be completed successfully"));
        connection.close();
    }

    /**
     * Expected: when the stream completes the write inline (as {@link TestStream} does, and as Netty can when the write
     * happens on the event loop), the listener error unwinds from the send callback into the {@code catch (Throwable)}
     * of {@code sendAndReceiveAsyncInternal} after the tracing callback has already run. The span must still be ended
     * exactly once and not marked failed, the user callback must be completed exactly once and successfully, and the
     * {@link Error} must reach the caller.
     */
    @Test
    void asyncOneWayCommandWithInlineWriteCompletionEndsSpanOnce() {
        // TestStream completes writeAsync inline.
        TestStream stream = new TestStream() {
        };
        InternalStreamConnection connection = createOpenConnection(stream, new ThrowingOnSucceededListener());
        RecordingSpan span = new RecordingSpan();
        FutureResultCallback<BsonDocument> callback = new FutureResultCallback<>();

        AssertionError thrown = assertThrows(AssertionError.class, () -> connection.sendAndReceiveAsync(
                createUnacknowledgedInsertCommand(), new BsonDocumentCodec(), createTracedOperationContext(span), callback));
        assertEquals("listener failed", thrown.getMessage());

        assertAll(
                () -> assertEquals(span.openScopeCount.get(), span.closeScopeCount.get(),
                        "scope must be closed even if the listener throws: opened " + span.openScopeCount.get()
                                + " scope(s) but closed " + span.closeScopeCount.get()),
                () -> assertEquals(1, span.endCount.get(),
                        "span must be ended exactly once: end() was called " + span.endCount.get() + " time(s)"),
                () -> assertEquals(0, span.errorCount.get(), "the write succeeded, so the span must not be marked failed"),
                () -> assertTrue(callback.isDone(), "the user callback must be completed even if the listener throws"),
                () -> assertNull(callback.get(0, TimeUnit.SECONDS), "the user callback must be completed successfully"));
        connection.close();
    }

    /**
     * Expected: when ending the span throws (Micrometer notifies {@code onStop} handlers without protection) while the
     * write completes inline, the user callback is still completed exactly once and successfully. The exception is then
     * a post-completion error: the {@code catch (Throwable)} of {@code sendAndReceiveAsyncInternal} logs and swallows it.
     */
    @Test
    void asyncOneWayCommandCompletesCallbackWhenSpanEndThrows() {
        // TestStream completes writeAsync inline.
        TestStream stream = new TestStream() {
        };
        InternalStreamConnection connection = createOpenConnection(stream, new CommandListener() {
        });
        RecordingSpan span = new RecordingSpan() {
            @Override
            public void end() {
                super.end();
                throw new IllegalStateException("onStop failed");
            }
        };
        FutureResultCallback<BsonDocument> callback = new FutureResultCallback<>();

        connection.sendAndReceiveAsync(createUnacknowledgedInsertCommand(), new BsonDocumentCodec(),
                createTracedOperationContext(span), callback);

        assertAll(
                () -> assertTrue(callback.isDone(), "the user callback must be completed even if ending the span throws"),
                () -> assertNull(callback.get(0, TimeUnit.SECONDS), "the user callback must be completed successfully"),
                () -> assertEquals(1, span.endCount.get(),
                        "span must be ended exactly once: end() was called " + span.endCount.get() + " time(s)"),
                () -> assertEquals(0, span.errorCount.get(), "the write succeeded, so the span must not be marked failed"),
                () -> assertEquals(span.openScopeCount.get(), span.closeScopeCount.get(),
                        "scope must be closed: opened " + span.openScopeCount.get()
                                + " scope(s) but closed " + span.closeScopeCount.get()));
        connection.close();
    }

    private static CommandMessage createUnacknowledgedInsertCommand() {
        BsonDocument insert = new BsonDocument("insert", new BsonString("coll"))
                .append("documents", new BsonArray(singletonList(new BsonDocument("_id", new BsonInt32(1)))))
                .append("writeConcern", new BsonDocument("w", new BsonInt32(0)));
        return new CommandMessage("db", insert, NoOpFieldNameValidator.INSTANCE, primary(),
                MessageSettings.builder().maxWireVersion(LATEST_WIRE_VERSION).build(),
                false, EmptyMessageSequences.INSTANCE, SINGLE, null);
    }

    private static OperationContext createTracedOperationContext(final Span span) {
        TracingManager tracingManager = mock(TracingManager.class, mocked -> {
            when(mocked.isEnabled()).thenReturn(true);
            when(mocked.createTracingSpan(any(), any(), any(), any(), any())).thenReturn(span);
            when(mocked.isCommandPayloadEnabled()).thenReturn(false);
        });
        return new OperationContext(IgnorableRequestContext.INSTANCE, NoOpSessionContext.INSTANCE,
                new TimeoutContext(TimeoutSettings.DEFAULT), AsyncClientExecutor.NO_OP, tracingManager, null, null);
    }

    /** A {@link CommandListener} whose {@code commandSucceeded} throws an {@link Error}, as in the ticket. */
    private static final class ThrowingOnSucceededListener implements CommandListener {
        @Override
        public void commandSucceeded(final CommandSucceededEvent event) {
            throw new AssertionError("listener failed");
        }
    }

    /** A {@link Span} that counts lifecycle calls and exposes a fixed traceparent. */
    private static class RecordingSpan implements Span {
        private final AtomicInteger openScopeCount = new AtomicInteger();
        private final AtomicInteger closeScopeCount = new AtomicInteger();
        private final AtomicInteger endCount = new AtomicInteger();
        private final AtomicInteger errorCount = new AtomicInteger();

        @Override
        public SpanScope openScope() {
            openScopeCount.incrementAndGet();
            return closeScopeCount::incrementAndGet;
        }

        @Override
        public void setQueryText(final BsonDocument commandDocument) {
        }

        @Override
        public void event(final String event) {
        }

        @Override
        public void error(final Throwable throwable) {
            errorCount.incrementAndGet();
        }

        @Override
        public void end() {
            endCount.incrementAndGet();
        }

        @Override
        public TraceContext context() {
            return () -> TRACEPARENT;
        }

        @Override
        @Nullable
        public MongodbObservationContext getMongodbObservationContext() {
            return null;
        }

        @Override
        @Nullable
        public MongoNamespace getNamespace() {
            return null;
        }
    }
}
