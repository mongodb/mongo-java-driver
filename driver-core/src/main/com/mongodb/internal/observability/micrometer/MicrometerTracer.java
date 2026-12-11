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

import com.mongodb.internal.VisibleForTesting;
import com.mongodb.MongoNamespace;
import com.mongodb.internal.diagnostics.logging.Logger;
import com.mongodb.internal.diagnostics.logging.Loggers;
import com.mongodb.lang.Nullable;
import com.mongodb.observability.micrometer.DefaultMongodbObservationConvention;
import com.mongodb.observability.micrometer.MongodbObservation;
import com.mongodb.observability.micrometer.MongodbObservationContext;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationConvention;
import io.micrometer.observation.ObservationRegistry;
import io.micrometer.observation.ObservationView;
import org.bson.BsonDocument;
import org.bson.BsonReader;
import org.bson.json.JsonMode;
import org.bson.json.JsonWriter;
import org.bson.json.JsonWriterSettings;

import java.io.StringWriter;

import static com.mongodb.internal.VisibleForTesting.AccessModifier.PRIVATE;
import static com.mongodb.observability.micrometer.MongodbObservation.MONGODB_TRANSACTION;
import static com.mongodb.internal.observability.micrometer.TracingManager.ENV_OBSERVABILITY_QUERY_TEXT_MAX_LENGTH;
import static com.mongodb.internal.EnvironmentProvider.getEnv;
import static java.util.Optional.ofNullable;


/**
 * A {@link Tracer} implementation that delegates tracing operations to a Micrometer {@link ObservationRegistry}.
 * <p>
 * This class enables integration of MongoDB driver tracing with Micrometer-based tracing systems.
 * It provides integration with Micrometer to propagate observations into tracing API.
 * </p>
 *
 * @since 5.7
 */
public class MicrometerTracer implements Tracer {
    /**
     * {@code micrometer-tracing} is an optional dependency: consumers may have only {@code micrometer-observation}
     * on the classpath (e.g. metrics/logging-only observability setups). Guard any use of {@code io.micrometer.tracing.*}
     * types with this flag so that such setups never trigger a {@link NoClassDefFoundError} or {@link LinkageError}.
     */
    @VisibleForTesting(otherwise = PRIVATE)
    static final boolean MICROMETER_TRACING_ON_CLASSPATH = isMicrometerTracingOnClasspath();

    private static final Logger LOGGER = Loggers.getLogger("observability");

    private final ObservationRegistry observationRegistry;
    private final boolean allowCommandPayload;
    private final int textMaxLength;
    private final ObservationConvention<MongodbObservationContext> convention;
    /**
     * Whether a scope failure has already been logged at WARN by this tracer; later ones are logged at DEBUG.
     */

    private static boolean isMicrometerTracingOnClasspath() {
        try {
            Class.forName("io.micrometer.tracing.handler.TracingObservationHandler",
                    false, MicrometerTracer.class.getClassLoader());
            return true;
        } catch (ClassNotFoundException | LinkageError e) {
            return false;
        }
    }

    /**
     * Constructs a new {@link MicrometerTracer} instance.
     *
     * @param observationRegistry The Micrometer {@link ObservationRegistry} to delegate tracing operations to.
     * @param allowCommandPayload Whether to allow command payloads in the trace context.
     * @param textMaxLength       The maximum length for query text truncation.
     * @param customConvention    A custom observation convention, or null to use the default.
     */
    public MicrometerTracer(final ObservationRegistry observationRegistry, final boolean allowCommandPayload,
            final int textMaxLength, @Nullable final ObservationConvention<MongodbObservationContext> customConvention) {
        this.allowCommandPayload = allowCommandPayload;
        this.observationRegistry = observationRegistry;
        this.textMaxLength = ofNullable(getEnv(ENV_OBSERVABILITY_QUERY_TEXT_MAX_LENGTH))
                .map(Integer::parseInt)
                .orElse(textMaxLength);
        this.convention = customConvention != null ? customConvention : new DefaultMongodbObservationConvention();
    }

    @Override
    public Span nextSpan(final MongodbObservation observationType, final String name,
            @Nullable final TraceContext parent, @Nullable final MongoNamespace namespace) {
        Observation observation = getObservation(observationType, name);

        if (parent instanceof MicrometerTraceContext) {
            Observation parentObservation = ((MicrometerTraceContext) parent).observation;
            if (parentObservation != null) {
                observation.parentObservation(parentObservation);
            }
        }

        Observation started = observation.start();
        // The tracing handler attaches the span during start(); its recording state is only knowable afterwards.
        // Without micrometer-tracing on the classpath there is no span to ask, and every span counts as recording.
        if (MICROMETER_TRACING_ON_CLASSPATH && !MicrometerTracingSupport.isRecording(started)) {
            Observation.Context context = started.getContext();
            if (context instanceof MongodbObservationContext) {
                ((MongodbObservationContext) context).setRecording(false);
            }
        }
        return new MicrometerSpan(started, observationRegistry, namespace, textMaxLength);
    }

    @Override
    public boolean isEnabled() {
        return true;
    }

    @Override
    public boolean includeCommandPayload() {
        return allowCommandPayload;
    }

    private Observation getObservation(final MongodbObservation observationType, final String name) {
        return observationType.observation(observationRegistry, () -> {
            MongodbObservationContext ctx = new MongodbObservationContext();
            ctx.setObservationType(observationType);
            return ctx;
        }).observationConvention(convention).contextualName(name);
    }
    /**
     * Represents a Micrometer-based trace context.
     */
    private static class MicrometerTraceContext implements TraceContext {
        private final Observation observation;

        /**
         * Constructs a new {@link MicrometerTraceContext} instance with an associated Observation.
         *
         * @param observation The Micrometer {@link Observation}, or null if none exists.
         */
        MicrometerTraceContext(@Nullable final Observation observation) {
            this.observation = observation;
        }

        @Override
        @Nullable
        public String traceParent() {
            if (observation == null) {
                return null;
            }
            if (!MICROMETER_TRACING_ON_CLASSPATH) {
                return null;
            }
            return MicrometerTracingSupport.traceParent(observation);
        }

        /**
         * The server ({@code validateW3CTraceparent}) rejects ids that are not exactly the expected
         * length of lowercase hex, or that are all zeroes. Never emit a traceparent it would reject.
         */
        @SuppressWarnings("BooleanMethodIsAlwaysInverted")
        static boolean isValidNonZeroLowercaseHex(@Nullable final String value, final int expectedLength) {
            if (value == null || value.length() != expectedLength) {
                return false;
            }
            boolean nonZero = false;
            for (int i = 0; i < value.length(); i++) {
                char c = value.charAt(i);
                if (!((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'))) {
                    return false;
                }
                if (c != '0') {
                    nonZero = true;
                }
            }
            return nonZero;
        }
    }

    /**
     * Isolates all hard references to {@code io.micrometer.tracing.*} types. This class must only be loaded/invoked
     * after {@link #MICROMETER_TRACING_ON_CLASSPATH} has been confirmed {@code true}, so that JVMs which resolve
     * classes referenced by bytecode eagerly (e.g. during verification) do not trigger a {@link NoClassDefFoundError}
     * when {@code micrometer-tracing} is absent from the classpath.
     */
    private static final class MicrometerTracingSupport {
        /**
         * Reports whether the tracing SDK is recording the span that Micrometer Tracing attached to
         * {@code observation}.
         *
         * @param observation a started observation
         * @return {@code false} only when a span is attached and the SDK reports it as no-op (not recording);
         *         {@code true} when no span is attached, so that setups without a tracing handler behave as before
         */
        static boolean isRecording(final Observation observation) {
            io.micrometer.tracing.handler.TracingObservationHandler.TracingContext tracingContext =
                    observation.getContextView().get(io.micrometer.tracing.handler.TracingObservationHandler.TracingContext.class);
            if (tracingContext == null || tracingContext.getSpan() == null) {
                return true;
            }
            return !tracingContext.getSpan().isNoop();
        }

        /**
         * Computes the W3C {@code traceparent} for {@code observation}'s active span.
         *
         * @param observation the observation whose span supplies the trace context
         * @return the {@code traceparent} as specified by {@link TraceContext#traceParent()}, or {@code null} when
         *         {@code observation} has no span or its trace/span ids are missing, zero, or malformed
         */
        @Nullable
        static String traceParent(final Observation observation) {
            io.micrometer.tracing.handler.TracingObservationHandler.TracingContext tracingContext =
                    observation.getContextView().get(io.micrometer.tracing.handler.TracingObservationHandler.TracingContext.class);
            if (tracingContext == null || tracingContext.getSpan() == null) {
                return null;
            }
            // Span.context() is non-null by contract (the package is @NullMarked); a no-op span yields a
            // NOOP context whose empty ids fail the hex validation below.
            io.micrometer.tracing.TraceContext ctx = tracingContext.getSpan().context();
            String traceId = ctx.traceId();
            String spanId = ctx.spanId();
            if (!MicrometerTraceContext.isValidNonZeroLowercaseHex(traceId, 32)
                    || !MicrometerTraceContext.isValidNonZeroLowercaseHex(spanId, 16)) {
                return null;
            }
            Boolean sampled = ctx.sampled();
            return "00-" + traceId + "-" + spanId + (sampled != null && sampled ? "-01" : "-00");
        }
    }

    /**
     * Represents a Micrometer-based span.
     * <p>
     * Opening and closing its scope is guarded against application {@code ObservationHandler}s that throw; see {@link #openScope()}.
     * One residual remains by design: Micrometer stops notifying handlers at the first {@code onScopeClosed} that throws, so a
     * tracing handler registered before the throwing one may keep its own thread-local context on this span until an enclosing
     * scope closes, although the registry's current scope is restored.
     * </p>
     */
    static class MicrometerSpan implements Span {
        private final Observation observation;
        private final ObservationRegistry registry;
        @Nullable
        private final MongoNamespace namespace;
        private final int queryTextLength;

        /**
         * Constructs a new {@link MicrometerSpan} instance with an associated Observation and MongoDB namespace.
         *
         * @param observation     The Micrometer {@link Observation}, or null if none exists.
         * @param registry        The registry holding the thread's current observation scope.
         * @param namespace       The MongoDB namespace associated with the span.
         * @param queryTextLength The maximum length for query text truncation.
         */
        MicrometerSpan(final Observation observation, final ObservationRegistry registry, @Nullable final MongoNamespace namespace,
                final int queryTextLength) {
            this.namespace = namespace;
            this.observation = observation;
            this.registry = registry;
            this.queryTextLength = queryTextLength;
        }

        /**
         * Micrometer switches the registry's current scope before notifying handlers of {@code onScopeOpened}, and notifies
         * {@code onScopeClosed} before restoring the previous scope, both without protection. An application
         * {@code ObservationHandler} that throws would otherwise leave the thread stuck on this span and abort the driver's
         * work around the scope (for example a connection check-in). As with listener failures, a {@link RuntimeException}
         * is reported and swallowed; {@link Error}s propagate.
         */
        @Override
        public SpanScope openScope() {
            Observation.Scope previous = registry.getCurrentObservationScope();
            Observation.Scope scope;
            try {
                scope = observation.openScope();
            } catch (RuntimeException e) {
                restoreAfterFailedOpen(previous);
                reportScopeFailure("open", e);
                return SpanScope.NO_OP;
            }
            return () -> closeScope(scope, previous);
        }

        private void closeScope(final Observation.Scope scope, @Nullable final Observation.Scope previous) {
            try {
                scope.close();
            } catch (RuntimeException e) {
                // Micrometer notifies the handlers before restoring the previous scope, so force the restore. Micrometer also stops
                // notifying at the first handler that throws, so a tracing handler registered before the thrower may keep its
                // thread-local context on this span until an enclosing scope closes; that residual is accepted.
                registry.setCurrentObservationScope(previous);
                reportScopeFailure("close", e);
            }
        }

        private void restoreAfterFailedOpen(@Nullable final Observation.Scope previous) {
            Observation.Scope leaked = registry.getCurrentObservationScope();
            try {
                // closing the partially opened scope also lets handlers that did open (e.g. the tracing handler's thread-local) undo it.
                // It also notifies handlers that never opened; when the same observation is already open in an enclosing scope, such
                // a handler may undo the enclosing scope's tracing context for the rest of that scope. This is bounded: nothing stays
                // stale once the enclosing scope closes.
                if (leaked != null && leaked != previous && leaked.getCurrentObservation() == observation) {
                    leaked.close();
                }
            } catch (RuntimeException closeFailure) {
                // the thread-local is still forced back below and the open failure is reported by the caller
                LOGGER.trace("Ignoring a failure while closing a partially opened span scope", closeFailure);
            } finally {
                registry.setCurrentObservationScope(previous);
            }
        }

        private void reportScopeFailure(final String what, final RuntimeException e) {
            try {
                // an event rather than an error: the database operation itself did not fail. The event name stays fixed (the tracing
                // handler exports it as the span event name); the exception goes on the span as a high-cardinality key-value.
                observation.event(Observation.Event.of("mongodb.span.scope." + what + ".failed"));
                observation.highCardinalityKeyValue("mongodb.span.scope.failure", e.toString());
            } catch (RuntimeException eventFailure) {
                // handlers are notified of events without protection too; the log line below still carries the failure
                LOGGER.trace("Ignoring a failure while recording the span scope failure on the span", eventFailure);
            }
            String traceParent = context().traceParent();
            String span = traceParent == null ? "<unavailable>" : traceParent;
            String message = what.equals("open")
                    ? "Failed to open the span scope; work in it is not correlated with span " + span
                            + ". Recorded as an event on the span."
                    : "Failed to close the span scope; the thread's tracing context may remain on span " + span
                            + " until an enclosing scope closes. Recorded as an event on the span.";
            LOGGER.warn(message, e);
        }

        @Override
        public void setQueryText(final BsonDocument commandDocument) {
            MongodbObservationContext ctx = getMongodbObservationContext();
            if (ctx != null) {
                ctx.setQueryText((queryTextLength < Integer.MAX_VALUE)
                        ? getTruncatedBsonDocument(commandDocument)
                        : commandDocument.toString());
            }
        }

        @Override
        public void event(final String event) {
            observation.event(() -> event);
        }

        @Override
        public void error(final Throwable throwable) {
            observation.error(throwable);
        }

        @Override
        public void end() {
            observation.stop();
        }

        @Override
        public TraceContext context() {
            return new MicrometerTraceContext(observation);
        }

        @Override
        @Nullable
        public TraceContext parentContext() {
            ObservationView parent = observation.getContext().getParentObservation();
            return parent instanceof Observation ? new MicrometerTraceContext((Observation) parent) : null;
        }

        @Override
        @Nullable
        public TraceContext transactionContext() {
            ObservationView parent = observation.getContext().getParentObservation();
            if (!(parent instanceof Observation)) {
                return null;
            }
            Observation.ContextView parentContext = parent.getContextView();
            return parentContext instanceof MongodbObservationContext
                    && ((MongodbObservationContext) parentContext).getObservationType() == MONGODB_TRANSACTION
                    ? new MicrometerTraceContext((Observation) parent)
                    : null;
        }

        @Override
        @Nullable
        public MongodbObservationContext getMongodbObservationContext() {
            if (observation.getContext() instanceof MongodbObservationContext) {
                return (MongodbObservationContext) observation.getContext();
            }
            return null;
        }

        @Override
        @Nullable
        public MongoNamespace getNamespace() {
            return namespace;
        }

        private String getTruncatedBsonDocument(final BsonDocument commandDocument) {
            StringWriter writer = new StringWriter();

            try (BsonReader bsonReader = commandDocument.asBsonReader()) {
                JsonWriter jsonWriter = new JsonWriter(writer,
                        JsonWriterSettings.builder().outputMode(JsonMode.RELAXED)
                                .maxLength(queryTextLength)
                                .build());

                jsonWriter.pipe(bsonReader);

                if (jsonWriter.isTruncated()) {
                    writer.append(" ...");
                }

                return writer.toString();
            }
        }
    }
}
