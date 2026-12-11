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
import com.mongodb.lang.Nullable;
import com.mongodb.observability.micrometer.MongodbObservationContext;
import org.bson.BsonDocument;

/**
 * Represents a tracing span for the driver internal operations.
 * <p>
 * A span records information about a single operation, such as tags, events, errors, and its context.
 * Implementations can be used to propagate tracing information and record telemetry.
 * </p>
 * <p>
 * Spans can be used to trace different aspects of MongoDB driver activity:
 * <ul>
 *   <li><b>Command Spans</b>: Trace the execution of MongoDB commands (e.g., find, insert, update).</li>
 *   <li><b>Operation Spans</b>: Trace higher-level operations, which may include multiple commands or internal steps.</li>
 *   <li><b>Transaction Spans</b>: Trace the lifecycle of a transaction, including all operations and commands within it.</li>
 * </ul>
 *
 * @since 5.7
 */
public interface Span {
    /**
     * An empty / no-op implementation of the Span interface.
     * <p>
     * This implementation is used as a default when no actual tracing is required.
     * All methods in this implementation perform no operations and return default values.
     * </p>
     */
    Span EMPTY = new Span() {
        @Override
        public SpanScope openScope() {
            return SpanScope.NO_OP;
        }

        @Override
        public void setQueryText(final BsonDocument commandDocument) {
        }

        @Override
        public void event(final String event) {
        }

        @Override
        public void error(final Throwable throwable) {
        }

        @Override
        public void end() {
        }

        @Override
        public TraceContext context() {
            return TraceContext.EMPTY;
        }

        @Override
        @Nullable
        public MongoNamespace getNamespace() {
            return null;
        }

        @Override
        @Nullable
        public MongodbObservationContext getMongodbObservationContext() {
            return null;
        }
    };

    /**
     * Makes this span the current span on the calling thread until the returned scope is closed. Close it on the
     * same thread, normally with try-with-resources. Scopes nest: closing the inner one restores the outer.
     * Opening a scope after {@link #end()} is allowed.
     *
     * @return the scope, which must be closed on the calling thread
     */
    SpanScope openScope();

    /**
     * Sets the query text on the observation context from the given command document.
     * The document is converted to a JSON string and may be truncated based on configuration.
     *
     * @param commandDocument The BSON command document.
     */
    void setQueryText(BsonDocument commandDocument);

    /**
     * Records an event in the span.
     *
     * @param event The event description.
     */
    void event(String event);

    /**
     * Records an error for this span.
     *
     * @param throwable The error to record.
     */
    void error(Throwable throwable);

    /**
     * Ends the span, marking it as complete.
     */
    void end();

    /**
     * Retrieves the context associated with the span.
     *
     * @return The trace context associated with the span.
     */
    TraceContext context();

    /**
     * Retrieves the context of the span this span is nested under.
     *
     * @return The trace context of the parent span, or {@code null} if this span has no parent.
     */
    @Nullable
    default TraceContext parentContext() {
        return null;
    }

    /**
     * Retrieves the context of the transaction span this span is nested under.
     *
     * @return The trace context of the parent transaction span, or {@code null} if this span is not nested directly under a
     * transaction span.
     */
    @Nullable
    default TraceContext transactionContext() {
        return null;
    }

    /**
     * Retrieves the {@link MongodbObservationContext} associated with the span, if any.
     * Returns null for no-op spans or non-Micrometer implementations.
     *
     * @return The MongoDB observation context, or null.
     */
    @Nullable
    MongodbObservationContext getMongodbObservationContext();

    /**
     * Retrieves the MongoDB namespace associated with the span, if any.
     *
     * @return The MongoDB namespace, or null if none is associated.
     */
    @Nullable
    MongoNamespace getNamespace();

    /**
     * Runs an action while the span's scope is open on the calling thread, so that anything that reads the current
     * tracing context during the action (log appenders, MDC bridges, listeners) observes that span. The scope is
     * closed even if the action throws.
     *
     * @param span   the span to make current, or {@code null} to run the action without touching any scope
     * @param action the action to run
     */
    static void runInScope(@Nullable final Span span, final Runnable action) {
        if (span == null) {
            action.run();
            return;
        }
        try (SpanScope ignored = span.openScope()) {
            action.run();
        }
    }
}
