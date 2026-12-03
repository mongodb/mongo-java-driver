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

package com.mongodb.internal.observability.micrometer;

import com.mongodb.observability.micrometer.MongodbObservation;
import com.mongodb.observability.micrometer.MongodbObservationContext;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationHandler;
import io.micrometer.observation.ObservationRegistry;
import io.micrometer.tracing.handler.DefaultTracingObservationHandler;
import io.micrometer.tracing.test.simple.SimpleSpan;
import io.micrometer.tracing.test.simple.SimpleTracer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Verifies that {@link MicrometerTracer.MicrometerSpan#openScope()} isolates the thread's current observation and tracing
 * span from an application {@link ObservationHandler} that throws from {@code onScopeOpened} or {@code onScopeClosed}.
 * The throwing handler is registered after the tracing handler, so the tracing handler has already acted when it throws.
 */
class MicrometerSpanScopeGuardTest {
    private final SimpleTracer simpleTracer = new SimpleTracer();
    private final ObservationRegistry registry = ObservationRegistry.create();
    private final ThrowingHandler throwingHandler = new ThrowingHandler();
    private final MicrometerTracer tracer = new MicrometerTracer(registry, false, 1000, null);

    @BeforeEach
    void setUp() {
        registry.observationConfig()
                .observationHandler(new DefaultTracingObservationHandler(simpleTracer))
                .observationHandler(throwingHandler);
    }

    @AfterEach
    void tearDown() {
        assertNull(registry.getCurrentObservation(), "a test left an observation current");
        assertNull(simpleTracer.currentSpan(), "a test left a tracing span current");
    }

    @Test
    void openFailureRestoresThePreviousScopeAndReturnsNoOp() {
        Observation outer = Observation.start("outer", registry);
        try (Observation.Scope ignored = outer.openScope()) {
            SimpleSpan outerTracingSpan = simpleTracer.currentSpan();
            assertNotNull(outerTracingSpan);
            Span span = tracer.nextSpan(MongodbObservation.MONGODB_OPERATION, "insert", null, null);
            throwingHandler.onOpen = () -> new RuntimeException("thrown from onScopeOpened");

            SpanScope scope = assertDoesNotThrow(span::openScope);

            assertSame(outer, registry.getCurrentObservation());
            assertSame(outerTracingSpan, simpleTracer.currentSpan());
            assertDoesNotThrow(scope::close);
            assertSame(outer, registry.getCurrentObservation());
            assertSame(outerTracingSpan, simpleTracer.currentSpan());
            assertEquals(1, throwingHandler.events.size());
            assertEquals("mongodb.span.scope.open.failed", throwingHandler.events.get(0).getName());
            // the exception text must not become the exported event name; it is attached to the span as a key-value instead
            assertEquals("mongodb.span.scope.open.failed", throwingHandler.events.get(0).getContextualName());
            MongodbObservationContext context = span.getMongodbObservationContext();
            assertNotNull(context);
            assertTrue(context.getHighCardinalityKeyValues().stream().anyMatch(kv -> kv.getKey().equals("mongodb.span.scope.failure")
                    && kv.getValue().equals("java.lang.RuntimeException: thrown from onScopeOpened")),
                    "the span must carry the failure reason, got " + context.getHighCardinalityKeyValues());
            span.end();
        } finally {
            outer.stop();
        }
    }

    @Test
    void closeFailureRestoresThePreviousScope() {
        Observation outer = Observation.start("outer", registry);
        try (Observation.Scope outerScope = outer.openScope()) {
            Span span = tracer.nextSpan(MongodbObservation.MONGODB_OPERATION, "insert", null, null);
            throwingHandler.onClose = () -> new RuntimeException("thrown from onScopeClosed");

            SpanScope scope = span.openScope();
            assertNotNull(registry.getCurrentObservation());
            assertTrue(registry.getCurrentObservation().getContext() instanceof MongodbObservationContext);
            assertDoesNotThrow(scope::close);

            assertSame(outerScope, registry.getCurrentObservationScope());
            assertEquals(1, throwingHandler.events.size());
            assertEquals("mongodb.span.scope.close.failed", throwingHandler.events.get(0).getName());
            throwingHandler.onClose = null;
            span.end();
        } finally {
            outer.stop();
        }
    }

    @Test
    void runInScopeStillRunsTheActionWhenOpenFails() {
        Span span = tracer.nextSpan(MongodbObservation.MONGODB_OPERATION, "insert", null, null);
        throwingHandler.onOpen = () -> new RuntimeException("thrown from onScopeOpened");
        AtomicInteger runs = new AtomicInteger();

        Span.runInScope(span, runs::incrementAndGet);

        assertEquals(1, runs.get());
        assertNull(registry.getCurrentObservation());
        assertNull(simpleTracer.currentSpan());
        span.end();
    }

    @Test
    void handlerRethrowingTheSameExceptionFromCleanupAndEventDoesNotEscape() {
        Span span = tracer.nextSpan(MongodbObservation.MONGODB_OPERATION, "insert", null, null);
        RuntimeException preallocated = new RuntimeException("preallocated");
        throwingHandler.onOpen = () -> preallocated;
        throwingHandler.onClose = () -> preallocated;
        throwingHandler.onEventThrow = () -> preallocated;

        assertDoesNotThrow(() -> span.openScope().close());

        assertEquals(0, preallocated.getSuppressed().length, "the guard must not mutate the handler's exception");
        assertNull(registry.getCurrentObservation());
        throwingHandler.onOpen = null;
        throwingHandler.onClose = null;
        throwingHandler.onEventThrow = null;
        span.end();
        // the throwing handler is notified before the tracing handler on close, so the tracing handler never undid its scope:
        // the documented residual. Reset the tracing thread-local for the teardown check.
        simpleTracer.currentTraceContext().newScope(null).close();
    }

    @Test
    void errorsFromHandlersPropagate() {
        Span span = tracer.nextSpan(MongodbObservation.MONGODB_OPERATION, "insert", null, null);
        throwingHandler.onOpen = () -> new AssertionError("thrown from onScopeOpened");
        try {
            assertThrows(AssertionError.class, span::openScope);
        } finally {
            // the guard deliberately does not handle Errors, so undo the partially opened scope here
            throwingHandler.onOpen = null;
            Observation.Scope leaked = registry.getCurrentObservationScope();
            assertNotNull(leaked, "the Error escaped before Micrometer could restore the scope");
            leaked.close();
            span.end();
        }
    }

    private static final class ThrowingHandler implements ObservationHandler<Observation.Context> {
        private volatile Supplier<Throwable> onOpen;
        private volatile Supplier<Throwable> onClose;
        private volatile Supplier<Throwable> onEventThrow;
        private final List<Observation.Event> events = new CopyOnWriteArrayList<>();

        @Override
        public boolean supportsContext(final Observation.Context context) {
            return context instanceof MongodbObservationContext;
        }

        @Override
        public void onScopeOpened(final Observation.Context context) {
            throwIfSet(onOpen);
        }

        @Override
        public void onScopeClosed(final Observation.Context context) {
            throwIfSet(onClose);
        }

        @Override
        public void onEvent(final Observation.Event event, final Observation.Context context) {
            events.add(event);
            throwIfSet(onEventThrow);
        }

        private static void throwIfSet(final Supplier<Throwable> supplier) {
            if (supplier == null) {
                return;
            }
            Throwable t = supplier.get();
            if (t instanceof RuntimeException) {
                throw (RuntimeException) t;
            }
            throw (Error) t;
        }
    }
}
