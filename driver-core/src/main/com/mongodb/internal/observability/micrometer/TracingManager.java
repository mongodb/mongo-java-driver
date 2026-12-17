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
import com.mongodb.ServerAddress;
import com.mongodb.UnixServerAddress;
import com.mongodb.connection.ConnectionId;
import com.mongodb.internal.MongoNamespaceHelper;
import com.mongodb.internal.connection.CommandMessage;
import com.mongodb.internal.connection.OperationContext;
import com.mongodb.internal.session.SessionContext;
import com.mongodb.lang.Nullable;
import com.mongodb.observability.ObservabilitySettings;
import com.mongodb.observability.micrometer.MicrometerObservabilitySettings;
import com.mongodb.observability.micrometer.MongodbObservation;
import com.mongodb.observability.micrometer.MongodbObservationContext;
import io.micrometer.observation.ObservationRegistry;

import java.util.function.Predicate;
import java.util.function.Supplier;

import static com.mongodb.observability.micrometer.MongodbObservation.MONGODB_COMMAND;
import static com.mongodb.observability.micrometer.MongodbObservation.MONGODB_OPERATION;
import static com.mongodb.observability.micrometer.MongodbObservation.MONGODB_TRANSACTION;
import static com.mongodb.internal.EnvironmentProvider.getEnv;

/**
 * Manages tracing spans for MongoDB driver activities.
 * <p>
 * This class provides methods to create and manage spans for commands, operations and transactions.
 * It integrates with a {@link Tracer} to propagate tracing information and record telemetry.
 * </p>
 */
public class TracingManager {
    /**
     * A no-op instance of the TracingManager used when tracing is disabled.
     */
    public static final TracingManager NO_OP = new TracingManager(null);
    private final Tracer tracer;
    private final boolean enableCommandPayload;

    /**
     * If set, this will enable/disable tracing even when an observationRegistry has been passed
     */
    public static final String ENV_OBSERVABILITY_ENABLED = "OBSERVABILITY_MONGODB_ENABLED";

    /**
     * If set, this will truncate the command payload captured in the tracing span to the specified length.
     */
    public static final String ENV_OBSERVABILITY_QUERY_TEXT_MAX_LENGTH = "OBSERVABILITY_MONGODB_QUERY_TEXT_MAX_LENGTH";

    /**
     * Constructs a new TracingManager with the specified observation registry.
     * @param observabilitySettings The observation registry to use for tracing operations, may be null.
     */
    public TracingManager(@Nullable final ObservabilitySettings observabilitySettings) {
        if (observabilitySettings == null) {
            tracer = Tracer.NO_OP;
            enableCommandPayload = false;

        } else {
            MicrometerObservabilitySettings settings;
            if (observabilitySettings instanceof MicrometerObservabilitySettings) {
                settings = (MicrometerObservabilitySettings) observabilitySettings;
            } else {
                throw new IllegalArgumentException("Only Micrometer based observability is currently supported");
            }

            String envOtelInstrumentationEnabled = getEnv(ENV_OBSERVABILITY_ENABLED);
            boolean enableTracing = true;
            if (envOtelInstrumentationEnabled != null) {
                enableTracing = Boolean.parseBoolean(envOtelInstrumentationEnabled);
            }

            ObservationRegistry observationRegistry = settings.getObservationRegistry();
            tracer = enableTracing && observationRegistry != null
                    ? new MicrometerTracer(observationRegistry, settings.isEnableCommandPayloadTracing(),
                            settings.getMaxQueryTextLength(), settings.getObservationConvention())
                    : Tracer.NO_OP;

            this.enableCommandPayload = tracer.includeCommandPayload();
        }
    }

    /**
     * Creates a new span with the specified observation type, name and parent trace context.
     *
     * @param observationType The observation type (operation or command).
     * @param name            The name of the span.
     * @param parentContext   The parent trace context to associate with the span.
     * @return The created span.
     */
    public Span addSpan(final MongodbObservation observationType, final String name,
            @Nullable final TraceContext parentContext) {
        return tracer.nextSpan(observationType, name, parentContext, null);
    }

    /**
     * Creates a new span with the specified observation type, name, parent trace context,
     * and MongoDB namespace.
     *
     * @param observationType The observation type (operation or command).
     * @param name            The name of the span.
     * @param parentContext   The parent trace context to associate with the span.
     * @param namespace       The MongoDB namespace associated with the operation.
     * @return The created span.
     */
    public Span addSpan(final MongodbObservation observationType, final String name,
            @Nullable final TraceContext parentContext, final MongoNamespace namespace) {
        return tracer.nextSpan(observationType, name, parentContext, namespace);
    }

    /**
     * Creates a new transaction span for the specified server session.
     *
     * @return The created transaction span.
     */
    public Span addTransactionSpan() {
        return tracer.nextSpan(MONGODB_TRANSACTION, "transaction", null, null);
    }

    /**
     * Checks whether tracing is enabled.
     *
     * @return True if tracing is enabled, false otherwise.
     */
    public boolean isEnabled() {
        return tracer.isEnabled();
    }

    /**
     * Checks whether command payload tracing is enabled.
     *
     * @return True if command payload tracing is enabled, false otherwise.
     */
    public boolean isCommandPayloadEnabled() {
        return enableCommandPayload;
    }


    /** Create a tracing span for the given command message.
     * <p>
     * The span is only created if tracing is enabled and the command is not security-sensitive.
     * It populates domain fields on the span's {@link MongodbObservationContext} (command name, namespace,
     * server address, connection ID, session/transaction info, cursor ID for getMore commands).
     * The {@link com.mongodb.observability.micrometer.DefaultMongodbObservationConvention} reads these fields at observation stop time
     * to produce the final tag key-values.
     *
     * @param message          the command message to trace
     * @param operationContext the operation context containing tracing and session information
     * @param isSensitiveCommand a predicate that determines if a command is security-sensitive based on its name
     * @param serverAddressSupplier a supplier that provides the server address when needed
     * @param connectionIdSupplier a supplier that provides the connection ID when needed
     * @return the created {@link Span}, or {@code null} if tracing is not enabled or the command is security-sensitive
     */
    @Nullable
    public Span createTracingSpan(final CommandMessage message,
            final OperationContext operationContext,
            final Predicate<String> isSensitiveCommand,
            final Supplier<ServerAddress> serverAddressSupplier,
            final Supplier<ConnectionId> connectionIdSupplier
            ) {

       if (!isEnabled()) {
            return null;
        }
        String commandName = message.getCommandName();
        if (isSensitiveCommand.test(commandName)) {
            return null;
        }

        Span operationSpan = operationContext.getTracingSpan();
        Span span = addSpan(MONGODB_COMMAND, commandName, operationSpan != null ? operationSpan.context() : null);

        // Resolve namespace from parent operation span or message
        String namespace;
        String collection = "";
        if (operationSpan != null) {
            MongoNamespace parentNamespace = operationSpan.getNamespace();
            if (parentNamespace != null) {
                namespace = parentNamespace.getDatabaseName();
                collection = isNoCollection(parentNamespace.getCollectionName()) ? "" : parentNamespace.getCollectionName();
            } else {
                namespace = message.getDatabase();
            }
        } else {
            namespace = message.getDatabase();
        }

        // Populate domain fields on MongodbObservationContext — the convention reads these to produce tags
        MongodbObservationContext mongodbContext = span.getMongodbObservationContext();
        if (mongodbContext != null) {
            mongodbContext.setCommandName(commandName);
            mongodbContext.setDatabaseName(namespace);
            if (!collection.isEmpty()) {
                mongodbContext.setCollectionName(collection);
            }

            ServerAddress serverAddress = serverAddressSupplier.get();
            mongodbContext.setServerAddress(serverAddress);
            mongodbContext.setUnixSocket(serverAddress instanceof UnixServerAddress);

            ConnectionId connectionId = connectionIdSupplier.get();
            mongodbContext.setConnectionId(connectionId);

            Long getMoreCursorId = message.getGetMoreCursorId();
            if (getMoreCursorId != null) {
                mongodbContext.setCursorId(getMoreCursorId);
            }

            SessionContext sessionContext = operationContext.getSessionContext();
            if (sessionContext.hasSession() && !sessionContext.isImplicitSession()) {
                mongodbContext.setTransactionNumber(sessionContext.getTransactionNumber());
                mongodbContext.setSessionId(String.valueOf(sessionContext.getSessionId()
                        .get(sessionContext.getSessionId().getFirstKey())
                        .asBinary().asUuid()));
            }
        }

        return span;
    }

    /**
     * Creates an operation-level tracing span for a database command.
     * <p>
     * The span is named "{commandName} {database}[.{collection}]" and tagged with standard
     * low-cardinality attributes (system, namespace, collection, operation name, operation summary).
     * The span is also set on the {@link OperationContext} for use by downstream command-level tracing.
     *
     * @param transactionSpan  the active transaction span (for parent context), or null
     * @param operationContext the operation context to attach the span to
     * @param commandName      the name of the command (e.g. "find", "insert")
     * @param namespace        the MongoDB namespace for the operation
     * @return the created span, or null if tracing is disabled
     */
    @Nullable
    public Span createOperationSpan(@Nullable final TransactionSpan transactionSpan,
            final OperationContext operationContext, final String commandName, final MongoNamespace namespace) {
        if (!isEnabled()) {
            return null;
        }
        Span span = createOperationSpan(transactionSpan != null ? transactionSpan.getContext() : null, commandName, namespace);
        operationContext.setTracingSpan(span);
        return span;
    }

    private Span createOperationSpan(@Nullable final TraceContext parentContext, final String commandName,
            final MongoNamespace namespace) {
        String name = commandName + " " + namespace.getDatabaseName()
                + (isNoCollection(namespace.getCollectionName()) ? "" : "." + namespace.getCollectionName());

        Span span = addSpan(MONGODB_OPERATION, name, parentContext, namespace);

        // Populate domain fields on MongodbObservationContext — the convention reads these to produce tags
        MongodbObservationContext mongodbContext = span.getMongodbObservationContext();
        if (mongodbContext != null) {
            mongodbContext.setCommandName(commandName);
            mongodbContext.setDatabaseName(namespace.getDatabaseName());
            if (!isNoCollection(namespace.getCollectionName())) {
                mongodbContext.setCollectionName(namespace.getCollectionName());
            }
        }
        return span;
    }

    /**
     * Creates the operation span for a {@code getMore} the caller drives on a cursor.
     * <p>
     * The span is not nested under the operation span that created the cursor: it is a sibling of that span. It is parented on
     * the transaction span the cursor was created under, if any. Otherwise, it is parented on the current span of the
     * application if {@code inheritCursorParent} is {@code false}, or on the parent of the operation span that created the
     * cursor if it is {@code true}. It carries the id of the cursor the {@code getMore} operates on.
     *
     * @param cursorOperationContext the operation context of the cursor
     * @param namespace              the namespace of the cursor
     * @param cursorId               the id of the cursor the {@code getMore} is sent for
     * @param inheritCursorParent    whether to parent the span on the parent of the operation span that created the cursor. An
     *                               asynchronous cursor may send a {@code getMore} from the network I/O thread that delivered the
     *                               previous batch, for example when a Reactive Streams subscriber requests more in
     *                               {@code onNext}. No application span is current on that thread.
     * @return the operation context to execute the {@code getMore} with, whose operation span is the created span
     */
    public OperationContext createGetMoreOperationSpan(final OperationContext cursorOperationContext, final MongoNamespace namespace,
            final long cursorId, final boolean inheritCursorParent) {
        if (!isEnabled()) {
            return cursorOperationContext;
        }
        // The span that created the cursor is a child of the transaction span when the cursor was created in a transaction
        Span cursorSpan = cursorOperationContext.getTracingSpan();
        TraceContext parentContext = cursorSpan == null ? null
                : inheritCursorParent ? cursorSpan.parentContext() : cursorSpan.transactionContext();
        Span span = createOperationSpan(parentContext, "getMore", namespace);
        setCursorId(span, cursorId);
        return cursorOperationContext.withTracingSpan(span);
    }

    /**
     * Whether the collection name denotes no collection: {@code $cmd}, or {@code $cmd.<command>} for a cursor that targets no
     * collection, such as one from {@code listCollections}. Such spans are named after the database only ({@code getMore db}).
     */
    private static boolean isNoCollection(final String collectionName) {
        return MongoNamespaceHelper.COMMAND_COLLECTION_NAME.equalsIgnoreCase(collectionName)
                || collectionName.startsWith(MongoNamespaceHelper.COMMAND_COLLECTION_NAME + ".");
    }

    /**
     * Records the id of the cursor a command created on its command span and on the operation span it is nested under.
     * A cursor id of {@code 0} means no cursor remains open on the server, so it is not recorded.
     * <p>
     * For a {@code getMore}, the span already has the cursor id the driver sent, and the reply carries either that same id or
     * {@code 0}. Recording the reply's id therefore never changes the cursor id of a {@code getMore} span.
     *
     * @param commandSpan      the command span
     * @param operationContext the operation context of the command
     * @param cursorId         the cursor id the server returned
     */
    public static void setCreatedCursorId(final Span commandSpan, final OperationContext operationContext, final long cursorId) {
        if (cursorId == 0) {
            return;
        }
        setCursorId(commandSpan, cursorId);
        Span operationSpan = operationContext.getTracingSpan();
        if (operationSpan != null) {
            setCursorId(operationSpan, cursorId);
        }
    }

    private static void setCursorId(final Span span, final long cursorId) {
        MongodbObservationContext mongodbContext = span.getMongodbObservationContext();
        if (mongodbContext != null) {
            mongodbContext.setCursorId(cursorId);
        }
    }
}
