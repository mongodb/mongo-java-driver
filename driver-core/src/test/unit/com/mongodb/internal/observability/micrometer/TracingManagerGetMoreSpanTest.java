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

import com.mongodb.MongoNamespace;
import com.mongodb.internal.IgnorableRequestContext;
import com.mongodb.internal.TimeoutContext;
import com.mongodb.internal.TimeoutSettings;
import com.mongodb.internal.connection.NoOpSessionContext;
import com.mongodb.internal.connection.OperationContext;
import com.mongodb.observability.ObservabilitySettings;
import com.mongodb.observability.micrometer.MongodbObservationContext;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import io.micrometer.tracing.handler.DefaultTracingObservationHandler;
import io.micrometer.tracing.otel.bridge.OtelCurrentTraceContext;
import io.micrometer.tracing.otel.bridge.OtelTracer;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.samplers.Sampler;
import org.junit.jupiter.api.Test;

import static com.mongodb.assertions.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

/**
 * Verifies {@link TracingManager#createGetMoreOperationSpan}.
 */
class TracingManagerGetMoreSpanTest {
    private static final MongoNamespace NAMESPACE = new MongoNamespace("db", "coll");
    private static final long CURSOR_ID = 42;

    private final ObservationRegistry registry = registry();
    private final TracingManager tracingManager = new TracingManager(
            ObservabilitySettings.micrometerBuilder().observationRegistry(registry).build());

    @Test
    void returnsTheCursorContextWhenTracingIsDisabled() {
        OperationContext cursorContext = operationContext();
        assertSame(cursorContext, TracingManager.NO_OP.createGetMoreOperationSpan(cursorContext, NAMESPACE, CURSOR_ID, false));
    }

    @Test
    void returnsACopyCarryingTheGetMoreSpanAndLeavesTheCursorContextUnchanged() {
        OperationContext cursorContext = operationContext();
        Span find = assertNotNull(tracingManager.createOperationSpan(null, cursorContext, "find", NAMESPACE));

        OperationContext getMoreContext = tracingManager.createGetMoreOperationSpan(cursorContext, NAMESPACE, CURSOR_ID, false);

        assertNotSame(cursorContext, getMoreContext);
        assertEquals(cursorContext.getId(), getMoreContext.getId());
        assertSame(find, cursorContext.getTracingSpan());
        MongodbObservationContext getMore = observationContext(getMoreContext);
        assertEquals("getMore", getMore.getCommandName());
        assertEquals("db", getMore.getDatabaseName());
        assertEquals("coll", getMore.getCollectionName());
        assertEquals(CURSOR_ID, getMore.getCursorId());
        assertNull(assertNotNull(getMoreContext.getTracingSpan()).parentContext());
        end(getMoreContext, find);
    }

    @Test
    void cursorWithoutACollectionGetsASpanWithoutACollection() {
        OperationContext cursorContext = operationContext();
        Span listCollections = assertNotNull(tracingManager.createOperationSpan(null, cursorContext, "listCollections",
                new MongoNamespace("db", "$cmd")));

        OperationContext getMoreContext = tracingManager.createGetMoreOperationSpan(cursorContext,
                new MongoNamespace("db", "$cmd.listCollections"), CURSOR_ID, false);

        MongodbObservationContext getMore = observationContext(getMoreContext);
        assertEquals("db", getMore.getDatabaseName());
        assertNull(getMore.getCollectionName());
        end(getMoreContext, listCollections);
    }

    @Test
    void getMoreSpanIsParentedOnTheTransactionSpanOfTheCursor() {
        TransactionSpan transaction = new TransactionSpan(tracingManager);
        OperationContext cursorContext = operationContext();
        Span find = assertNotNull(tracingManager.createOperationSpan(transaction, cursorContext, "find", NAMESPACE));

        for (boolean inheritCursorParent : new boolean[] {false, true}) {
            OperationContext getMoreContext = tracingManager.createGetMoreOperationSpan(cursorContext, NAMESPACE, CURSOR_ID,
                    inheritCursorParent);
            assertEquals(transaction.getContext().traceParent(),
                    assertNotNull(assertNotNull(getMoreContext.getTracingSpan()).parentContext()).traceParent());
            end(getMoreContext);
        }
        end(cursorContext, find);
        transaction.finalizeTransactionSpan("COMMITTED");
    }

    @Test
    void getMoreSpanIsParentedOnTheApplicationSpanOfTheCursorOnlyWhenInheritingIt() {
        Observation application = Observation.start("application", registry);
        OperationContext cursorContext = operationContext();
        Span find;
        try (Observation.Scope ignored = application.openScope()) {
            find = assertNotNull(tracingManager.createOperationSpan(null, cursorContext, "find", NAMESPACE));
        }

        // no application span is current here, as on the network I/O thread that sends an asynchronous getMore
        OperationContext inherited = tracingManager.createGetMoreOperationSpan(cursorContext, NAMESPACE, CURSOR_ID, true);
        OperationContext current = tracingManager.createGetMoreOperationSpan(cursorContext, NAMESPACE, CURSOR_ID, false);

        assertEquals(assertNotNull(find.parentContext()).traceParent(),
                assertNotNull(assertNotNull(inherited.getTracingSpan()).parentContext()).traceParent());
        assertNull(assertNotNull(current.getTracingSpan()).parentContext());
        end(inherited);
        end(current, find);
        application.stop();
    }

    @Test
    void getMoreSpanIsNotParentedOnAnOperationSpanTheCursorWasCreatedUnderUnlessInheritingIt() {
        // the cursor's span is nested under another MongoDB operation span, not a transaction span
        OperationContext outerContext = operationContext();
        Span outer = assertNotNull(tracingManager.createOperationSpan(null, outerContext, "aggregate", NAMESPACE));
        OperationContext cursorContext = operationContext();
        Span find;
        try (SpanScope ignored = outer.openScope()) {
            find = assertNotNull(tracingManager.createOperationSpan(null, cursorContext, "find", NAMESPACE));
        }

        OperationContext inherited = tracingManager.createGetMoreOperationSpan(cursorContext, NAMESPACE, CURSOR_ID, true);
        OperationContext current = tracingManager.createGetMoreOperationSpan(cursorContext, NAMESPACE, CURSOR_ID, false);

        assertEquals(outer.context().traceParent(),
                assertNotNull(assertNotNull(inherited.getTracingSpan()).parentContext()).traceParent());
        assertNull(assertNotNull(current.getTracingSpan()).parentContext());
        end(inherited);
        end(current, find, outer);
    }

    private static MongodbObservationContext observationContext(final OperationContext operationContext) {
        return assertNotNull(assertNotNull(operationContext.getTracingSpan()).getMongodbObservationContext());
    }

    private static void end(final OperationContext getMoreContext, final Span... others) {
        assertNotNull(getMoreContext.getTracingSpan()).end();
        for (Span other : others) {
            other.end();
        }
    }

    private static OperationContext operationContext() {
        return new OperationContext(IgnorableRequestContext.INSTANCE, NoOpSessionContext.INSTANCE,
                new TimeoutContext(TimeoutSettings.DEFAULT), null);
    }

    private static ObservationRegistry registry() {
        SdkTracerProvider provider = SdkTracerProvider.builder().setSampler(Sampler.alwaysOn()).build();
        OtelTracer otelTracer = new OtelTracer(provider.get("test"), new OtelCurrentTraceContext(), event -> { });
        ObservationRegistry registry = ObservationRegistry.create();
        registry.observationConfig().observationHandler(new DefaultTracingObservationHandler(otelTracer));
        return registry;
    }
}
