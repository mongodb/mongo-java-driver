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

import com.mongodb.LoggerSettings;
import com.mongodb.MongoClientException;
import com.mongodb.MongoCommandException;
import com.mongodb.MongoCompressor;
import com.mongodb.MongoException;
import com.mongodb.MongoExecutionTimeoutException;
import com.mongodb.MongoInternalException;
import com.mongodb.MongoInterruptedException;
import com.mongodb.MongoOperationTimeoutException;
import com.mongodb.MongoSocketClosedException;
import com.mongodb.MongoSocketReadException;
import com.mongodb.MongoSocketReadTimeoutException;
import com.mongodb.MongoSocketWriteException;
import com.mongodb.MongoSocketWriteTimeoutException;
import com.mongodb.ServerAddress;
import com.mongodb.annotations.NotThreadSafe;
import com.mongodb.connection.AsyncCompletionHandler;
import com.mongodb.connection.ClusterConnectionMode;
import com.mongodb.connection.ClusterId;
import com.mongodb.connection.ConnectionDescription;
import com.mongodb.connection.ConnectionId;
import com.mongodb.connection.ServerConnectionState;
import com.mongodb.connection.ServerDescription;
import com.mongodb.connection.ServerId;
import com.mongodb.connection.ServerType;
import com.mongodb.event.CommandListener;
import com.mongodb.internal.ResourceUtil;
import com.mongodb.internal.TimeoutContext;
import com.mongodb.internal.VisibleForTesting;
import com.mongodb.internal.annotations.DeadAsync;
import com.mongodb.internal.annotations.GeneratedAsync;
import com.mongodb.internal.annotations.HasAsync;
import com.mongodb.internal.async.AsyncSupplier;
import com.mongodb.internal.async.HoistedLocal;
import com.mongodb.internal.async.SingleResultCallback;
import com.mongodb.internal.logging.StructuredLogger;
import com.mongodb.internal.observability.micrometer.Span;
import com.mongodb.internal.session.SessionContext;
import com.mongodb.internal.time.Timeout;
import com.mongodb.lang.Nullable;
import com.mongodb.observability.micrometer.MongodbObservationContext;
import org.bson.BsonBinaryReader;
import org.bson.BsonDocument;
import org.bson.BsonSerializationException;
import org.bson.ByteBuf;
import org.bson.codecs.BsonDocumentCodec;
import org.bson.codecs.Decoder;
import org.bson.io.ByteBufferBsonInput;

import java.io.IOException;
import java.net.SocketTimeoutException;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

import static com.mongodb.assertions.Assertions.assertNotNull;
import static com.mongodb.assertions.Assertions.assertNull;
import static com.mongodb.assertions.Assertions.isTrue;
import static com.mongodb.assertions.Assertions.notNull;
import static com.mongodb.internal.ExceptionUtils.mapUnlessError;
import static com.mongodb.internal.ExceptionUtils.rethrowIfError;
import static com.mongodb.internal.TimeoutContext.createMongoTimeoutException;
import static com.mongodb.internal.async.AsyncRunnable.beginAsync;
import static com.mongodb.internal.connection.Authenticator.shouldAuthenticate;
import static com.mongodb.internal.connection.CommandHelper.HELLO;
import static com.mongodb.internal.connection.CommandHelper.LEGACY_HELLO;
import static com.mongodb.internal.connection.CommandHelper.LEGACY_HELLO_LOWER;
import static com.mongodb.internal.connection.MessageHeader.MESSAGE_HEADER_LENGTH;
import static com.mongodb.internal.connection.OpCode.OP_COMPRESSED;
import static com.mongodb.internal.connection.ProtocolHelper.createSpecialWriteConcernException;
import static com.mongodb.internal.connection.ProtocolHelper.getClusterTime;
import static com.mongodb.internal.connection.ProtocolHelper.getCommandFailureException;
import static com.mongodb.internal.connection.ProtocolHelper.getMessageSettings;
import static com.mongodb.internal.connection.ProtocolHelper.getOperationTime;
import static com.mongodb.internal.connection.ProtocolHelper.getRecoveryToken;
import static com.mongodb.internal.connection.ProtocolHelper.getSnapshotTimestamp;
import static com.mongodb.internal.connection.ProtocolHelper.isCommandOk;
import static com.mongodb.internal.logging.LogMessage.Level.DEBUG;
import static com.mongodb.internal.thread.InterruptionUtil.translateInterruptedException;
import static java.util.Arrays.asList;

/**
 * <p>This class is not part of the public API and may be removed or changed at any time</p>
 */
@NotThreadSafe
public class InternalStreamConnection implements InternalConnection {

    private static volatile boolean recordEverything = false;

    /**
     * Will attempt to record events to the command listener that are usually
     * suppressed.
     *
     * @param recordEverything whether to attempt to record everything
     */
    @VisibleForTesting(otherwise = VisibleForTesting.AccessModifier.PRIVATE)
    public static void setRecordEverything(final boolean recordEverything) {
        InternalStreamConnection.recordEverything = recordEverything;
    }

    private static final Set<String> SECURITY_SENSITIVE_COMMANDS = new HashSet<>(asList(
            "authenticate",
            "saslStart",
            "saslContinue",
            "getnonce",
            "createUser",
            "updateUser",
            "copydbgetnonce",
            "copydbsaslstart",
            "copydb"));

    private static final Set<String> SECURITY_SENSITIVE_HELLO_COMMANDS = new HashSet<>(asList(
            HELLO,
            LEGACY_HELLO,
            LEGACY_HELLO_LOWER));

    private final ClusterConnectionMode clusterConnectionMode;
    @Nullable
    private final Authenticator authenticator;
    private final boolean isMonitoringConnection;
    private final ServerId serverId;
    private final ConnectionGenerationSupplier connectionGenerationSupplier;
    private final StreamFactory streamFactory;
    private final InternalConnectionInitializer connectionInitializer;
    private volatile ConnectionDescription description;
    private volatile ServerDescription initialServerDescription;
    private volatile Stream stream;

    private final AtomicBoolean isClosed = new AtomicBoolean();
    private final AtomicBoolean opened = new AtomicBoolean();
    private final AtomicBoolean authenticated = new AtomicBoolean();

    private final List<MongoCompressor> compressorList;
    private final LoggerSettings loggerSettings;
    private final CommandListener commandListener;
    @Nullable private volatile Compressor sendCompressor;
    private final Map<Byte, Compressor> compressorMap;
    private volatile boolean hasMoreToCome;
    private volatile int responseTo;
    private int generation = NOT_INITIALIZED_GENERATION;

    // Package-level access provided to avoid duplicating the list in test code
    static Set<String> getSecuritySensitiveCommands() {
        return Collections.unmodifiableSet(SECURITY_SENSITIVE_COMMANDS);
    }

    // Package-level access provided to avoid duplicating the list in test code
    static Set<String> getSecuritySensitiveHelloCommands() {
        return Collections.unmodifiableSet(SECURITY_SENSITIVE_HELLO_COMMANDS);
    }

    @VisibleForTesting(otherwise = VisibleForTesting.AccessModifier.PRIVATE)
    public InternalStreamConnection(final ClusterConnectionMode clusterConnectionMode, final ServerId serverId,
            final ConnectionGenerationSupplier connectionGenerationSupplier,
            final StreamFactory streamFactory, final List<MongoCompressor> compressorList,
            final CommandListener commandListener, final InternalConnectionInitializer connectionInitializer) {
        this(clusterConnectionMode, null, false, serverId, connectionGenerationSupplier, streamFactory, compressorList,
                LoggerSettings.builder().build(), commandListener, connectionInitializer);
    }

    public InternalStreamConnection(final ClusterConnectionMode clusterConnectionMode,
            @Nullable final Authenticator authenticator,
            final boolean isMonitoringConnection,
            final ServerId serverId,
            final ConnectionGenerationSupplier connectionGenerationSupplier,
            final StreamFactory streamFactory, final List<MongoCompressor> compressorList,
            final LoggerSettings loggerSettings,
            final CommandListener commandListener, final InternalConnectionInitializer connectionInitializer) {
        this.clusterConnectionMode = clusterConnectionMode;
        this.authenticator = authenticator;
        this.isMonitoringConnection = isMonitoringConnection;
        this.serverId = notNull("serverId", serverId);
        this.connectionGenerationSupplier = notNull("connectionGeneration", connectionGenerationSupplier);
        this.streamFactory = notNull("streamFactory", streamFactory);
        this.compressorList = notNull("compressorList", compressorList);
        this.compressorMap = createCompressorMap(compressorList);
        this.loggerSettings = loggerSettings;
        this.commandListener = commandListener;
        this.connectionInitializer = notNull("connectionInitializer", connectionInitializer);
        description = new ConnectionDescription(serverId);
        initialServerDescription = ServerDescription.builder()
                .address(serverId.getAddress())
                .type(ServerType.UNKNOWN)
                .state(ServerConnectionState.CONNECTING)
                .build();
        if (clusterConnectionMode != ClusterConnectionMode.LOAD_BALANCED) {
            generation = connectionGenerationSupplier.getGeneration();
        }
    }

    @Override
    public ConnectionDescription getDescription() {
        return description;
    }

    @Override
    public ServerDescription getInitialServerDescription() {
       return initialServerDescription;
    }

    @Override
    public int getGeneration() {
        return generation;
    }

    @HasAsync
    @Override
    public void open(final OperationContext originalOperationContext) {
        isTrue("Open already called", stream == null);
        stream = streamFactory.create(serverId.getAddress());
        OperationContext operationContext = originalOperationContext;
        boolean beforeHandshake = true;
        try {
            stream.open(operationContext);
            InternalConnectionInitializationDescription initializationDescription = connectionInitializer.startHandshake(this, operationContext);
            beforeHandshake = false;

            operationContext = operationContext.withOverride(TimeoutContext::withNewlyStartedMaintenanceTimeout);
            initAfterHandshakeStart(initializationDescription);

            initializationDescription = connectionInitializer.finishHandshake(this, initializationDescription, operationContext);
            initAfterHandshakeFinish(initializationDescription);
        } catch (Throwable t) {
            close();
            if (beforeHandshake) {
                BackpressureErrorLabeler.applyLabelsIfEligible(t);
            }
            rethrowIfError(t);
            throw MongoException.fromThrowableNonNull(t);
        }
    }

    @GeneratedAsync
    @Override
    public void openAsync(final OperationContext originalOperationContext, final SingleResultCallback<Void> callback) {
        HoistedLocal<Boolean> beforeHandshake = HoistedLocal.unassigned();
        HoistedLocal<OperationContext> operationContext = HoistedLocal.unassigned();
        beginAsync().thenRun(c -> {
            isTrue("Open already called", stream == null);
            stream = streamFactory.create(serverId.getAddress());
            operationContext.set(originalOperationContext);
            beforeHandshake.set(true);
            c.complete(c);
        }).thenRun(c -> {
            beginAsync().thenRun(c2 -> {
                stream.openAsync(operationContext.get(), c2.asHandler());
            }).<InternalConnectionInitializationDescription>thenSupply(c2 -> {
                connectionInitializer.startHandshakeAsync(this, operationContext.get(), c2);
            }).<InternalConnectionInitializationDescription>thenApply((initializationDescription, c2) -> {
                try {
                    beforeHandshake.set(false);
                    operationContext.set(operationContext.get().withOverride(TimeoutContext::withNewlyStartedMaintenanceTimeout));
                    initAfterHandshakeStart(initializationDescription);
                } catch (Exception e) {
                    c2.completeExceptionally(e);
                    return;
                }
                connectionInitializer.finishHandshakeAsync(this, initializationDescription, operationContext.get(), c2);
            }).thenConsume((initializationDescription, c2) -> {
                initAfterHandshakeFinish(initializationDescription);
                c2.complete(c2);
            }).onErrorIf(t -> true, (t, c2) -> {
                close();
                if (beforeHandshake.get()) {
                    BackpressureErrorLabeler.applyLabelsIfEligible(t);
                }
                rethrowIfError(t);
                throw MongoException.fromThrowableNonNull(t);
            }).finish(c);
        }).finish(callback);
    }

    @DeadAsync("replaced by generated openAsync")
    @SuppressWarnings("unused")
    public void openAsyncDefunct(final OperationContext originalOperationContext, final SingleResultCallback<Void> callback) {
        // note: the generated openAsync guards with isTrue("Open already called", stream == null), as sync does
        assertNull(stream);
        OperationContext operationContext = originalOperationContext;
        try {
            stream = streamFactory.create(serverId.getAddress());
            stream.openAsync(operationContext, new AsyncCompletionHandler<Void>() {

                @Override
                public void completed(@Nullable final Void aVoid) {
                    connectionInitializer.startHandshakeAsync(InternalStreamConnection.this, operationContext,
                            (initialResult, initialException) -> {
                                    if (initialException != null) {
                                        close();
                                        BackpressureErrorLabeler.applyLabelsIfEligible(initialException);
                                        // bug: delivered unwrapped; sync wraps a non-MongoException via fromThrowableNonNull
                                        callback.onResult(null, initialException);
                                    } else {
                                        assertNotNull(initialResult);
                                        // bug: a throw here escapes this callback without close() or completing callback
                                        initAfterHandshakeStart(initialResult);
                                        finishHandshakeAsync(
                                                initialResult,
                                                operationContext.withOverride(TimeoutContext::withNewlyStartedMaintenanceTimeout),
                                                callback);
                                    }
                            });
                }

                @Override
                public void failed(final Throwable t) {
                    close();
                    BackpressureErrorLabeler.applyLabelsIfEligible(t);
                    callback.onResult(null, t);
                }
            });
        } catch (Throwable t) {
            // note: the generated openAsync passes a streamFactory.create() failure on without close() or labels, as sync does
            close();
            BackpressureErrorLabeler.applyLabelsIfEligible(t);
            callback.onResult(null, t);
        }
    }

    @DeadAsync("only used by openAsyncDefunct; generated openAsync calls connectionInitializer.finishHandshakeAsync directly")
    private void finishHandshakeAsync(final InternalConnectionInitializationDescription initialResult,
                                      final OperationContext operationContext,
                                      final SingleResultCallback<Void> callback) {
        connectionInitializer.finishHandshakeAsync(InternalStreamConnection.this, initialResult, operationContext,
                (completedResult, completedException) ->  {
                    if (completedException != null) {
                        close();
                        // bug: delivered unwrapped; sync wraps a non-MongoException via fromThrowableNonNull
                        callback.onResult(null, completedException);
                    } else {
                        assertNotNull(completedResult);
                        // bug: a throw here escapes this callback without close() or completing callback
                        initAfterHandshakeFinish(completedResult);
                        callback.onResult(null, null);
                    }
                });
    }

    private void initAfterHandshakeStart(final InternalConnectionInitializationDescription initializationDescription) {
        description = initializationDescription.getConnectionDescription();
        initialServerDescription = initializationDescription.getServerDescription();

        if (clusterConnectionMode == ClusterConnectionMode.LOAD_BALANCED) {
            generation = connectionGenerationSupplier.getGeneration(assertNotNull(description.getServiceId()));
        }
    }

    private void initAfterHandshakeFinish(final InternalConnectionInitializationDescription initializationDescription) {
        description = initializationDescription.getConnectionDescription();
        initialServerDescription = initializationDescription.getServerDescription();
        opened.set(true);
        authenticated.set(true);
        sendCompressor = findSendCompressor(description);
    }

    private Map<Byte, Compressor> createCompressorMap(final List<MongoCompressor> compressorList) {
        Map<Byte, Compressor> compressorMap = new HashMap<>(this.compressorList.size());

        for (MongoCompressor mongoCompressor : compressorList) {
            Compressor compressor = createCompressor(mongoCompressor);
            compressorMap.put(compressor.getId(), compressor);
        }
        return compressorMap;
    }

    @Nullable
    private Compressor findSendCompressor(final ConnectionDescription description) {
        if (description.getCompressors().isEmpty()) {
            return null;
        }

        String firstCompressorName = description.getCompressors().get(0);

        for (Compressor compressor : compressorMap.values()) {
            if (compressor.getName().equals(firstCompressorName)) {
                return compressor;
            }
        }

        throw new MongoInternalException("Unexpected compressor negotiated: " + firstCompressorName);
    }

    private Compressor createCompressor(final MongoCompressor mongoCompressor) {
        switch (mongoCompressor.getName()) {
            case "zlib":
                return new ZlibCompressor(mongoCompressor);
            case "snappy":
                return new SnappyCompressor();
            case "zstd":
                return new ZstdCompressor();
            default:
                throw new MongoClientException("Unsupported compressor " + mongoCompressor.getName());
        }
    }

    @Override
    public void close() {
        // All but the first call is a no-op
        if (!isClosed.getAndSet(true) && (stream != null)) {
            stream.close();
        }
    }

    @Override
    public boolean opened() {
        return opened.get();
    }

    @Override
    public boolean isClosed() {
        return isClosed.get();
    }

    @Nullable
    @Override
    public <T> T sendAndReceive(final CommandMessage message, final Decoder<T> decoder, final OperationContext operationContext) {
        Supplier<T> sendAndReceiveInternal = () -> sendAndReceiveInternal(
                message, decoder, operationContext);
        try {
            return sendAndReceiveInternal.get();
        } catch (MongoCommandException e) {
            if (reauthenticationIsTriggered(e)) {
                return reauthenticateAndRetry(sendAndReceiveInternal, operationContext);
            }
            throw e;
        }
    }

    @Override
    public <T> void sendAndReceiveAsync(final CommandMessage message, final Decoder<T> decoder,
                                        final OperationContext operationContext,
                                        final SingleResultCallback<T> callback) {

        AsyncSupplier<T> sendAndReceiveAsyncInternal = c -> sendAndReceiveAsyncInternal(
                message, decoder, operationContext, c);
        beginAsync().<T>thenSupply(c -> {
            sendAndReceiveAsyncInternal.getAsync(c);
        }).onErrorIf(e -> reauthenticationIsTriggered(e), (t, c) -> {
            reauthenticateAndRetryAsync(sendAndReceiveAsyncInternal, operationContext, c);
        }).finish(callback);
    }

    private <T> T reauthenticateAndRetry(final Supplier<T> operation, final OperationContext operationContext) {
        authenticated.set(false);
        assertNotNull(authenticator).reauthenticate(this, operationContext);
        authenticated.set(true);
        return operation.get();
    }

    private <T> void reauthenticateAndRetryAsync(final AsyncSupplier<T> operation,
            final OperationContext operationContext,
            final SingleResultCallback<T> callback) {
        beginAsync().thenRun(c -> {
            authenticated.set(false);
            assertNotNull(authenticator).reauthenticateAsync(this, operationContext, c);
        }).<T>thenSupply((c) -> {
            authenticated.set(true);
            operation.getAsync(c);
        }).finish(callback);
    }

    public boolean reauthenticationIsTriggered(@Nullable final Throwable t) {
        if (!shouldAuthenticate(authenticator, this.description)) {
            return false;
        }
        if (t instanceof MongoCommandException) {
            MongoCommandException e = (MongoCommandException) t;
            return e.getErrorCode() == 391;
        }
        return false;
    }

    @Nullable
    private <T> T sendAndReceiveInternal(final CommandMessage message, final Decoder<T> decoder,
            final OperationContext operationContext) {
        CommandEventSender commandEventSender;
        Span tracingSpan;
        try (ByteBufferBsonOutput bsonOutput = new ByteBufferBsonOutput(this)) {
            message.encode(bsonOutput, operationContext);
            tracingSpan = operationContext
                    .getTracingManager()
                    .createTracingSpan(message,
                            operationContext,
                            () -> message.getCommandDocument(bsonOutput),
                            cmdName -> SECURITY_SENSITIVE_COMMANDS.contains(cmdName)
                                    || SECURITY_SENSITIVE_HELLO_COMMANDS.contains(cmdName),
                            () -> getDescription().getServerAddress(),
                            () -> getDescription().getConnectionId()
                    );
            boolean isLoggingCommandNeeded = isLoggingCommandNeeded();
            boolean isTracingCommandPayloadNeeded = tracingSpan != null && operationContext.getTracingManager().isCommandPayloadEnabled();

            // Only hydrate the command document if necessary
            BsonDocument commandDocument = null;
            if (isLoggingCommandNeeded || isTracingCommandPayloadNeeded) {
                commandDocument = message.getCommandDocument(bsonOutput);
            }
            if (isLoggingCommandNeeded) {
                commandEventSender = new LoggingCommandEventSender(
                        SECURITY_SENSITIVE_COMMANDS, SECURITY_SENSITIVE_HELLO_COMMANDS, description, commandListener,
                        operationContext, message, commandDocument,
                        COMMAND_PROTOCOL_LOGGER, loggerSettings);
                commandEventSender.sendStartedEvent();
            } else {
                commandEventSender = new NoOpCommandEventSender();
            }
            if (isTracingCommandPayloadNeeded) {
                tracingSpan.setQueryText(commandDocument);
            }
            if (tracingSpan != null) {
                tracingSpan.openScope();
            }

            try {
                sendCommandMessage(message, bsonOutput, operationContext);
            } catch (Exception e) {
                if (tracingSpan != null) {
                    tracingSpan.error(e);
                    tracingSpan.closeScope();
                    tracingSpan.end();
                }
                commandEventSender.sendFailedEvent(e);
                throw e;
            }
        }

        if (message.isResponseExpected()) {
            return receiveCommandMessageResponse(decoder, commandEventSender, operationContext, tracingSpan);
        } else {
            commandEventSender.sendSucceededEventForOneWayCommand();
            if (tracingSpan != null) {
                tracingSpan.closeScope();
                tracingSpan.end();
            }
            return null;
        }
    }

    @Override
    public <T> void send(final CommandMessage message, final Decoder<T> decoder, final OperationContext operationContext) {
        try (ByteBufferBsonOutput bsonOutput = new ByteBufferBsonOutput(this)) {
            message.encode(bsonOutput, operationContext);
            sendCommandMessage(message, bsonOutput, operationContext);
            if (message.isResponseExpected()) {
                hasMoreToCome = true;
            }
        }
    }

    @Override
    public <T> T receive(final Decoder<T> decoder, final OperationContext operationContext) {
        isTrue("Response is expected", hasMoreToCome);
        return receiveCommandMessageResponse(decoder, new NoOpCommandEventSender(), operationContext, null);
    }

    @Override
    public boolean hasMoreToCome() {
        return hasMoreToCome;
    }

    private void sendCommandMessage(final CommandMessage message, final ByteBufferBsonOutput bsonOutput,
            final OperationContext operationContext) {

        Compressor localSendCompressor = sendCompressor;
        if (localSendCompressor == null || SECURITY_SENSITIVE_COMMANDS.contains(message.getCommandDocument(bsonOutput).getFirstKey())) {
            trySendMessage(message, bsonOutput, operationContext);
        } else {
            ByteBufferBsonOutput compressedBsonOutput;
            List<ByteBuf> byteBuffers = bsonOutput.getByteBuffers();
            try {
                CompressedMessage compressedMessage = new CompressedMessage(message.getOpCode(), byteBuffers, localSendCompressor,
                        getMessageSettings(description, initialServerDescription));
                compressedBsonOutput = new ByteBufferBsonOutput(this);
                compressedMessage.encode(compressedBsonOutput, operationContext);
            } finally {
                ResourceUtil.release(byteBuffers);
                bsonOutput.close();
            }
            trySendMessage(message, compressedBsonOutput, operationContext);
        }
        responseTo = message.getId();
    }

    private void trySendMessage(final CommandMessage message, final ByteBufferBsonOutput bsonOutput,
            final OperationContext operationContext) {
        Timeout.onExistsAndExpired(operationContext.getTimeoutContext().timeoutIncludingRoundTrip(), () -> {
            throw TimeoutContext.createMongoRoundTripTimeoutException();
        });
        List<ByteBuf> byteBuffers = bsonOutput.getByteBuffers();
        try {
            sendMessage(byteBuffers, message.getId(), operationContext);
        } finally {
            ResourceUtil.release(byteBuffers);
            bsonOutput.close();
        }
    }

    private <T> T receiveCommandMessageResponse(final Decoder<T> decoder, final CommandEventSender commandEventSender,
            final OperationContext operationContext, @Nullable final Span tracingSpan) {
        try {
            ResponseBuffers responseBuffers = receiveCommandResponseBuffers(commandEventSender, operationContext, tracingSpan);
            return processCommandResponse(decoder, responseBuffers, commandEventSender, operationContext, tracingSpan);
        } finally {
            if (tracingSpan != null) {
                tracingSpan.closeScope();
                tracingSpan.end();
            }
        }
    }

    /**
     * Reads the framed command response off the wire. A read-path failure closes the connection itself (see
     * {@link #receiveResponseBuffers}) if the stream may be desynchronized, so here we only emit the failed
     * event and propagate. Read failures never reach {@link #onCommandFailure}, so {@link #connectionIsReusable}
     * is only ever applied to post-read failures — those for which its contract literally holds. This mirrors
     * the async path, where read failures are delivered through the {@code MessageHeaderCallback} error branch.
     */
    private ResponseBuffers receiveCommandResponseBuffers(final CommandEventSender commandEventSender,
            final OperationContext operationContext, @Nullable final Span tracingSpan) {
        try {
            return receiveResponseBuffers(operationContext);
        } catch (Throwable t) {
            commandEventSender.sendFailedEvent(t);
            recordTracingError(tracingSpan, t);
            throw t;
        }
    }

    private <T> T processCommandResponse(final Decoder<T> decoder, final ResponseBuffers responseBuffersRead,
            final CommandEventSender commandEventSender, final OperationContext operationContext, @Nullable final Span tracingSpan) {
        boolean commandSuccessful = false;
        // try-with-resources so the response body buffer is released before the catch block runs, i.e.
        // before onCommandFailure may close the connection (NettyStream requires release-before-close).
        try (ResponseBuffers responseBuffers = responseBuffersRead) {
            assertResponseToMatches(responseBuffers, responseTo);
            updateSessionContext(operationContext.getSessionContext(), responseBuffers);
            if (!isCommandOk(responseBuffers)) {
                throw getCommandFailureException(responseBuffers.getResponseDocument(responseTo,
                        new BsonDocumentCodec()), description.getServerAddress(), operationContext.getTimeoutContext());
            }

            commandEventSender.sendSucceededEvent(responseBuffers);
            commandSuccessful = true;

            T commandResult = getCommandResult(decoder, responseBuffers, responseTo, operationContext.getTimeoutContext());
            hasMoreToCome = responseBuffers.getReplyHeader().hasMoreToCome();
            if (hasMoreToCome) {
                responseTo = responseBuffers.getReplyHeader().getRequestId();
            } else {
                responseTo = 0;
            }

            return commandResult;
        } catch (Throwable t) {
            onCommandFailure(t, commandSuccessful, commandEventSender);
            recordTracingError(tracingSpan, t);
            throw t;
        }
    }

    private void recordTracingError(@Nullable final Span tracingSpan, final Throwable t) {
        if (tracingSpan != null) {
            if (t instanceof MongoCommandException) {
                MongodbObservationContext ctx = tracingSpan.getMongodbObservationContext();
                if (ctx != null) {
                    ctx.setResponseStatusCode(String.valueOf(((MongoCommandException) t).getErrorCode()));
                }
            }
            tracingSpan.error(t);
        }
    }

    /**
     * Determines whether a failure raised while processing a command response leaves the connection
     * reusable. This predicate is only ever applied to <em>post-read</em> failures — those raised after
     * {@link #receiveResponseBuffers} (sync) or the {@code MessageHeaderCallback} (async) has fully read
     * the framed response off the wire. Read-path failures (including a CSOT read-timeout translated to
     * {@link MongoOperationTimeoutException}) are handled separately: the read path closes the connection
     * itself and never routes through this predicate, so no verdict here can leave a desynchronized stream
     * in the pool. The types below are reusable because the stream remains synchronized:
     * <ul>
     *     <li>{@link MongoCommandException} — an {@code ok: 0} error response (and subclasses)</li>
     *     <li>{@link MongoExecutionTimeoutException} — a server-side {@code MaxTimeMSExpired} ({@code ok: 0})
     *         error response; derived from the fully-read response body</li>
     *     <li>{@link MongoWriteConcernWithResponseException} — a write concern error carrying the response</li>
     *     <li>{@link MongoOperationTimeoutException} — a write concern timeout, or a server-side
     *         {@code MaxTimeMSExpired} ({@code ok: 0}) timeout wrapped for CSOT; both are derived from the response body</li>
     *     <li>{@link BsonSerializationException} — a corrupt BSON body whose exact byte count was still consumed</li>
     * </ul>
     * Any other failure (e.g. a responseTo mismatch or an unexpected error) may have left the stream
     * desynchronized, so the connection must be closed to prevent pool reuse.
     */
    private static boolean connectionIsReusable(final Throwable failure) {
        return failure instanceof MongoCommandException
                || failure instanceof MongoExecutionTimeoutException
                || failure instanceof MongoWriteConcernWithResponseException
                || failure instanceof MongoOperationTimeoutException
                || failure instanceof BsonSerializationException;
    }

    /**
     * Handles a failure raised while sending or processing a command, identically on the sync and async paths:
     * closes the connection unless the failure leaves it {@linkplain #connectionIsReusable reusable}, and emits a
     * command-failed event unless a succeeded event has already been sent.
     */
    private void onCommandFailure(final Throwable failure, final boolean commandSuccessful,
            final CommandEventSender commandEventSender) {
        if (!connectionIsReusable(failure)) {
            try {
                close();
            } catch (RuntimeException e) {
                failure.addSuppressed(e);
            }
        }
        if (!commandSuccessful) {
            commandEventSender.sendFailedEvent(failure);
        }
    }

    private <T> void sendAndReceiveAsyncInternal(final CommandMessage message, final Decoder<T> decoder,
                                                 final OperationContext operationContext, final SingleResultCallback<T> callback) {
        if (isClosed()) {
            callback.onResult(null, new MongoSocketClosedException("Can not read from a closed socket", getServerAddress()));
            return;
        }

        ByteBufferBsonOutput bsonOutput = new ByteBufferBsonOutput(this);
        ByteBufferBsonOutput compressedBsonOutput = new ByteBufferBsonOutput(this);

        Span tracingSpan = null;
        try {
            message.encode(bsonOutput, operationContext);

            tracingSpan = operationContext
                    .getTracingManager()
                    .createTracingSpan(message,
                            operationContext,
                            () -> message.getCommandDocument(bsonOutput),
                            cmdName -> SECURITY_SENSITIVE_COMMANDS.contains(cmdName)
                                    || SECURITY_SENSITIVE_HELLO_COMMANDS.contains(cmdName),
                            () -> getDescription().getServerAddress(),
                            () -> getDescription().getConnectionId()
                    );

            CommandEventSender commandEventSender;
            boolean isLoggingCommandNeeded = isLoggingCommandNeeded();
            boolean isTracingCommandPayloadNeeded = tracingSpan != null && operationContext.getTracingManager().isCommandPayloadEnabled();

            BsonDocument commandDocument = null;
            if (isLoggingCommandNeeded || isTracingCommandPayloadNeeded) {
                commandDocument = message.getCommandDocument(bsonOutput);
            }
            if (isLoggingCommandNeeded) {
                commandEventSender = new LoggingCommandEventSender(
                        SECURITY_SENSITIVE_COMMANDS, SECURITY_SENSITIVE_HELLO_COMMANDS, description, commandListener,
                        operationContext, message, commandDocument,
                        COMMAND_PROTOCOL_LOGGER, loggerSettings);
            } else {
                commandEventSender = new NoOpCommandEventSender();
            }
            if (isTracingCommandPayloadNeeded) {
                tracingSpan.setQueryText(commandDocument);
            }

            final Span commandSpan = tracingSpan;
            SingleResultCallback<T> tracingCallback = commandSpan == null ? callback : (result, t) -> {
                try {
                    if (t != null) {
                        if (t instanceof MongoCommandException) {
                            MongodbObservationContext ctx = commandSpan.getMongodbObservationContext();
                            if (ctx != null) {
                                ctx.setResponseStatusCode(String.valueOf(((MongoCommandException) t).getErrorCode()));
                            }
                        }
                        commandSpan.error(t);
                    }
                } finally {
                    commandSpan.end();
                    callback.onResult(result, t);
                }
            };

            commandEventSender.sendStartedEvent();
            Compressor localSendCompressor = sendCompressor;
            if (localSendCompressor == null || SECURITY_SENSITIVE_COMMANDS.contains(message.getCommandDocument(bsonOutput).getFirstKey())) {
                sendCommandMessageAsync(message.getId(), decoder, operationContext, tracingCallback, bsonOutput, commandEventSender,
                        message.isResponseExpected());
            } else {
                List<ByteBuf> byteBuffers = bsonOutput.getByteBuffers();
                try {
                    CompressedMessage compressedMessage = new CompressedMessage(message.getOpCode(), byteBuffers, localSendCompressor,
                            getMessageSettings(description, initialServerDescription));
                    compressedMessage.encode(compressedBsonOutput, operationContext);
                } finally {
                    ResourceUtil.release(byteBuffers);
                    bsonOutput.close();
                }
                sendCommandMessageAsync(message.getId(), decoder, operationContext, tracingCallback, compressedBsonOutput, commandEventSender,
                        message.isResponseExpected());
            }
        } catch (Throwable t) {
            bsonOutput.close();
            compressedBsonOutput.close();
            if (tracingSpan != null) {
                tracingSpan.error(t);
                tracingSpan.end();
            }
            callback.onResult(null, t);
        }
    }

    private <T> void sendCommandMessageAsync(final int messageId, final Decoder<T> decoder, final OperationContext operationContext,
                                             final SingleResultCallback<T> callback, final ByteBufferBsonOutput bsonOutput,
                                             final CommandEventSender commandEventSender, final boolean responseExpected) {
        boolean[] shouldReturn = {false};
        Timeout.onExistsAndExpired(operationContext.getTimeoutContext().timeoutIncludingRoundTrip(), () -> {
            bsonOutput.close();
            MongoOperationTimeoutException operationTimeoutException = TimeoutContext.createMongoRoundTripTimeoutException();
            commandEventSender.sendFailedEvent(operationTimeoutException);
            callback.onResult(null, operationTimeoutException);
            shouldReturn[0] = true;
        });
        if (shouldReturn[0]) {
            return;
        }

        List<ByteBuf> byteBuffers = bsonOutput.getByteBuffers();
        sendMessageAsync(byteBuffers, messageId, operationContext, (result, t) -> {
            ResourceUtil.release(byteBuffers);
            bsonOutput.close();
            if (t != null) {
                commandEventSender.sendFailedEvent(t);
                callback.onResult(null, t);
            } else if (!responseExpected) {
                commandEventSender.sendSucceededEventForOneWayCommand();
                callback.onResult(null, null);
            } else {
                readAsync(MESSAGE_HEADER_LENGTH, operationContext, new MessageHeaderCallback(operationContext, (responseBuffers, t1) -> {
                    if (t1 != null) {
                        commandEventSender.sendFailedEvent(t1);
                        callback.onResult(null, t1);
                        return;
                    }
                    assertNotNull(responseBuffers);
                    T commandResult = null;
                    boolean commandSuccessful = false;
                    Throwable failure = null;
                    try {
                        assertResponseToMatches(responseBuffers, messageId);
                        updateSessionContext(operationContext.getSessionContext(), responseBuffers);
                        boolean commandOk =
                                isCommandOk(new BsonBinaryReader(new ByteBufferBsonInput(responseBuffers.getBodyByteBuffer())));
                        responseBuffers.reset();
                        if (!commandOk) {
                            throw getCommandFailureException(
                                    responseBuffers.getResponseDocument(messageId, new BsonDocumentCodec()),
                                    description.getServerAddress(), operationContext.getTimeoutContext());
                        }
                        commandEventSender.sendSucceededEvent(responseBuffers);
                        commandSuccessful = true;

                        commandResult = getCommandResult(decoder, responseBuffers, messageId, operationContext.getTimeoutContext());
                    } catch (Throwable localThrowable) {
                        failure = localThrowable;
                    } finally {
                        responseBuffers.close();
                    }
                    if (failure != null) {
                        onCommandFailure(failure, commandSuccessful, commandEventSender);
                        callback.onResult(null, failure);
                        return;
                    }
                    callback.onResult(commandResult, null);
                }));
            }
        });
    }

    /**
     * Verifies that the {@code responseTo} in the reply header matches the {@code requestId} of the request just sent.
     * A mismatch means the stream is desynchronized — the reply belongs to a different request — so this check is made
     * as soon as the framed response has been read, before the body is processed. In particular it runs before
     * {@link #updateSessionContext} could advance session state (operation/cluster time, snapshot timestamp, recovery
     * token) from a reply that does not belong to this operation. The failure is raised on the same path that
     * {@linkplain #onCommandFailure handles command failures}, which closes the connection to keep the desynchronized
     * stream out of the pool.
     */
    private void assertResponseToMatches(final ResponseBuffers responseBuffers, final int requestId) {
        int actualResponseTo = responseBuffers.getReplyHeader().getResponseTo();
        if (requestId != actualResponseTo) {
            throw new MongoInternalException(ReplyMessage.responseToMismatchMessage(actualResponseTo, requestId));
        }
    }

    private <T> T getCommandResult(final Decoder<T> decoder,
                                   final ResponseBuffers responseBuffers,
                                   final int messageId,
                                   final TimeoutContext timeoutContext) {
        T result = new ReplyMessage<>(responseBuffers, decoder, messageId).getDocument();
        MongoException writeConcernBasedError = createSpecialWriteConcernException(responseBuffers,
                description.getServerAddress(),
                timeoutContext);
        if (writeConcernBasedError instanceof MongoOperationTimeoutException) {
            throw writeConcernBasedError;
        }
        if (writeConcernBasedError != null) {
            throw new MongoWriteConcernWithResponseException(writeConcernBasedError, result);
        }
        return result;
    }

    @HasAsync
    @Override
    public void sendMessage(final List<ByteBuf> byteBuffers, final int lastRequestId, final OperationContext operationContext) {
        notNull("stream is open", stream);
        if (isClosed()) {
            throw new MongoSocketClosedException("Cannot write to a closed stream", getServerAddress());
        }
        try {
            stream.write(byteBuffers, operationContext);
        } catch (Throwable t) {
            close();
            throwTranslatedWriteException(t, operationContext);
        }
    }

    @GeneratedAsync
    @Override
    public void sendMessageAsync(final List<ByteBuf> byteBuffers, final int lastRequestId, final OperationContext operationContext,
            final SingleResultCallback<Void> callback) {
        beginAsync().thenRun(c -> {
            notNull("stream is open", stream);
            if (isClosed()) {
                throw new MongoSocketClosedException("Cannot write to a closed stream", getServerAddress());
            }
            c.complete(c);
        }).thenRun(c -> {
            beginAsync().thenRun(c2 -> {
                stream.writeAsync(byteBuffers, operationContext, c2.asHandler());
            }).onErrorIf(t -> true, (t, c2) -> {
                close();
                throwTranslatedWriteException(t, operationContext);
                c2.complete(c2);
            }).finish(c);
        }).finish(callback);
    }

    @DeadAsync("replaced by generated sendMessageAsync")
    @SuppressWarnings("unused")
    public void sendMessageAsyncDefunct(
            final List<ByteBuf> byteBuffers,
            final int lastRequestId,
            final OperationContext operationContext,
            final SingleResultCallback<Void> callback) {
        beginAsync().thenRun((c) -> {
            notNull("stream is open", stream);
            if (isClosed()) {
                throw new MongoSocketClosedException("Cannot write to a closed stream", getServerAddress());
            }
            c.complete(c);
        }).thenRunTryCatchAsyncBlocks(c -> {
            stream.writeAsync(byteBuffers, operationContext, c.asHandler());
        }, Throwable.class, (t, c) -> {
            try {
                close();
                throwTranslatedWriteException(t, operationContext);
            } catch (Throwable translatedException) {
                c.completeExceptionally(translatedException);
            }
        }).finish(callback);
    }

    @HasAsync
    @Override
    public ResponseBuffers receiveMessage(final int responseTo, final OperationContext operationContext) {
        assertNotNull(stream);
        if (isClosed()) {
            throw new MongoSocketClosedException("Cannot read from a closed stream", getServerAddress());
        }

        return receiveResponseBuffers(operationContext);
    }

    @GeneratedAsync
    @Override
    public void receiveMessageAsync(final int responseTo, final OperationContext operationContext,
            final SingleResultCallback<ResponseBuffers> callback) {
        beginAsync().<ResponseBuffers>thenSupply(c -> {
            assertNotNull(stream);
            if (isClosed()) {
                throw new MongoSocketClosedException("Cannot read from a closed stream", getServerAddress());
            }
            receiveResponseBuffersAsync(operationContext, c);
        }).finish(callback);
    }

    @DeadAsync("replaced by generated receiveMessageAsync")
    @SuppressWarnings("unused")
    public void receiveMessageAsyncDefunct(final int responseTo, final OperationContext operationContext,
            final SingleResultCallback<ResponseBuffers> callback) {
        assertNotNull(stream);

        if (isClosed()) {
            callback.onResult(null, new MongoSocketClosedException("Can not read from a closed socket", getServerAddress()));
            return;
        }

        readAsync(MESSAGE_HEADER_LENGTH, operationContext, new MessageHeaderCallback(operationContext, (result, t) -> {
            if (t != null) {
                close();
                callback.onResult(null, t);
            } else {
                callback.onResult(result, null);
            }
        }));
    }

    private void readAsync(final int numBytes, final OperationContext operationContext, final SingleResultCallback<ByteBuf> callback) {
        if (isClosed()) {
            callback.onResult(null, new MongoSocketClosedException("Cannot read from a closed stream", getServerAddress()));
            return;
        }

        try {
            stream.readAsync(numBytes, operationContext, new AsyncCompletionHandler<ByteBuf>() {
                @Override
                public void completed(@Nullable final ByteBuf buffer) {
                    callback.onResult(buffer, null);
                }

                @Override
                public void failed(final Throwable t) {
                    close();
                    callback.onResult(null, mapUnlessError(t, e -> translateReadException(e, operationContext)));
                }
            });
        } catch (Throwable t) {
            close();
            callback.onResult(null, mapUnlessError(t, e -> translateReadException(e, operationContext)));
        }
    }

    private ConnectionId getId() {
        return description.getConnectionId();
    }

    private ServerAddress getServerAddress() {
        return description.getServerAddress();
    }

    private void updateSessionContext(final SessionContext sessionContext, final ResponseBuffers responseBuffers) {
        sessionContext.advanceOperationTime(getOperationTime(responseBuffers));
        sessionContext.advanceClusterTime(getClusterTime(responseBuffers));
        sessionContext.setSnapshotTimestamp(getSnapshotTimestamp(responseBuffers));
        if (sessionContext.hasActiveTransaction()) {
            BsonDocument recoveryToken = getRecoveryToken(responseBuffers);
            if (recoveryToken != null) {
                sessionContext.setRecoveryToken(recoveryToken);
            }
        }
    }

    private void throwTranslatedWriteException(final Throwable e, final OperationContext operationContext) {
        rethrowIfError(e);
        if (operationContext.getTimeoutContext().hasTimeoutMS()) {
            if (e instanceof MongoSocketWriteTimeoutException) {
                throw createMongoTimeoutException(e);
            } else if (e instanceof SocketTimeoutException) {
                // A blocking (SSL) write can surface the socket read-timeout as a bare SocketTimeoutException;
                // mirror translateReadException so it is reported as a timeout rather than a generic write error.
                throw createMongoTimeoutException(createWriteTimeoutException((SocketTimeoutException) e));
            }
        }

        if (e instanceof MongoException) {
            throw (MongoException) e;
        }
        Optional<MongoInterruptedException> interruptedException = translateInterruptedException(e, "Interrupted while sending message");
        if (interruptedException.isPresent()) {
            throw interruptedException.get();
        } else if (e instanceof IOException) {
            throw new MongoSocketWriteException("Exception sending message", getServerAddress(), e);
        } else {
            throw new MongoInternalException("Unexpected exception", e);
        }
    }

    private MongoSocketWriteTimeoutException createWriteTimeoutException(final SocketTimeoutException e) {
        return new MongoSocketWriteTimeoutException("Timeout while sending message", getServerAddress(), e);
    }

    private MongoException translateReadException(final Throwable e, final OperationContext operationContext) {
        if (operationContext.getTimeoutContext().hasTimeoutMS()) {
            if (e instanceof SocketTimeoutException) {
                return createMongoTimeoutException(createReadTimeoutException((SocketTimeoutException) e));
            } else if (e instanceof MongoSocketReadTimeoutException) {
                return createMongoTimeoutException((e));
            }
        }

        if (e instanceof MongoException) {
            return (MongoException) e;
        }
        Optional<MongoInterruptedException> interruptedException = translateInterruptedException(e, "Interrupted while receiving message");
        if (interruptedException.isPresent()) {
            return interruptedException.get();
        } else if (e instanceof SocketTimeoutException) {
            return createReadTimeoutException((SocketTimeoutException) e);
        } else if (e instanceof IOException) {
            return new MongoSocketReadException("Exception receiving message", getServerAddress(), e);
        } else if (e instanceof RuntimeException) {
            return new MongoInternalException("Unexpected runtime exception", e);
        } else {
            return new MongoInternalException("Unexpected exception", e);
        }
    }

    private  MongoSocketReadTimeoutException createReadTimeoutException(final SocketTimeoutException e) {
        return new MongoSocketReadTimeoutException("Timeout while receiving message",
                getServerAddress(), e);
    }

    @HasAsync
    private ResponseBuffers receiveResponseBuffers(final OperationContext operationContext) {
        try {
            ByteBuf messageHeaderBuffer = stream.read(MESSAGE_HEADER_LENGTH, operationContext);
            MessageHeader messageHeader = parseHeader(messageHeaderBuffer);

            ByteBuf messageBuffer = stream.read(messageHeader.getMessageLength() - MESSAGE_HEADER_LENGTH, operationContext);
            return assembleResponse(messageHeader, messageBuffer);
        } catch (Throwable t) {
            close();
            rethrowIfError(t);
            throw translateReadException(t, operationContext);
        }
    }

    @GeneratedAsync
    private void receiveResponseBuffersAsync(final OperationContext operationContext,
            final SingleResultCallback<ResponseBuffers> callback) {
        HoistedLocal<MessageHeader> messageHeader = HoistedLocal.unassigned();
        beginAsync().<ByteBuf>thenSupply(c -> {
            stream.readAsync(MESSAGE_HEADER_LENGTH, operationContext, c.asHandler());
        }).<ByteBuf>thenApply((messageHeaderBuffer, c) -> {
            messageHeader.set(parseHeader(messageHeaderBuffer));
            stream.readAsync(messageHeader.get().getMessageLength() - MESSAGE_HEADER_LENGTH, operationContext, c.asHandler());
        }).<ResponseBuffers>thenApply((messageBuffer, c) -> {
            c.complete(assembleResponse(messageHeader.get(), messageBuffer));
        }).onErrorIf(t -> true, (t, c) -> {
            close();
            rethrowIfError(t);
            throw translateReadException(t, operationContext);
        }).finish(callback);
    }

    private ResponseBuffers assembleResponse(final MessageHeader messageHeader, final ByteBuf messageBuffer) {
        boolean releaseMessageBuffer = true;
        try {
            if (messageHeader.getOpCode() == OP_COMPRESSED.getValue()) {
                CompressedHeader compressedHeader = new CompressedHeader(messageBuffer, messageHeader);

                Compressor compressor = getCompressor(compressedHeader);

                // The uncompressed buffer is allocated by us (not handed to ResponseBuffers until the last
                // statement of this branch), so it must be released if anything fails beforehand.
                ByteBuf uncompressedBuffer = getBuffer(compressedHeader.getUncompressedSize());
                try {
                    compressor.uncompress(messageBuffer, uncompressedBuffer);

                    uncompressedBuffer.flip();
                    return new ResponseBuffers(new ReplyHeader(uncompressedBuffer, compressedHeader), uncompressedBuffer);
                } catch (Throwable t) {
                    uncompressedBuffer.release();
                    throw t;
                }
            } else {
                ResponseBuffers responseBuffers = new ResponseBuffers(new ReplyHeader(messageBuffer, messageHeader), messageBuffer);
                releaseMessageBuffer = false;
                return responseBuffers;
            }
        } finally {
            if (releaseMessageBuffer) {
                messageBuffer.release();
            }
        }
    }

    private MessageHeader parseHeader(final ByteBuf messageHeaderBuffer) {
        MessageHeader messageHeader;
        try {
            messageHeader = new MessageHeader(messageHeaderBuffer, description.getMaxMessageSize());
        } finally {
            messageHeaderBuffer.release();
        }
        return messageHeader;
    }

    private Compressor getCompressor(final CompressedHeader compressedHeader) {
        Compressor compressor = compressorMap.get(compressedHeader.getCompressorId());
        if (compressor == null) {
            throw new MongoClientException("Unsupported compressor with identifier " + compressedHeader.getCompressorId());
        }
        return compressor;
    }

    @Override
    public ByteBuf getBuffer(final int size) {
        notNull("open", stream);
        return stream.getBuffer(size);
    }

    private class MessageHeaderCallback implements SingleResultCallback<ByteBuf> {
        private final OperationContext operationContext;
        private final SingleResultCallback<ResponseBuffers> callback;

        MessageHeaderCallback(final OperationContext operationContext, final SingleResultCallback<ResponseBuffers> callback) {
            this.operationContext = operationContext;
            this.callback = callback;
        }

        @Override
        public void onResult(@Nullable final ByteBuf result, @Nullable final Throwable t) {
            if (t != null) {
                callback.onResult(null, t);
                return;
            }
            MessageHeader messageHeader = null;
            Throwable headerParsingFailure = null;
            try {
                assertNotNull(result);
                messageHeader = new MessageHeader(result, description.getMaxMessageSize());
            } catch (Throwable localThrowable) {
                headerParsingFailure = localThrowable;
            } finally {
                if (result != null) {
                    result.release();
                }
            }
            if (headerParsingFailure != null) {
                // bug: parse failure delivered raw; sync wraps a non-MongoException
                // (BufferUnderflowException on a truncated buffer) via translateReadException
                close();
                callback.onResult(null, headerParsingFailure);
                return;
            }
            readAsync(messageHeader.getMessageLength() - MESSAGE_HEADER_LENGTH, operationContext,
                    new MessageCallback(messageHeader));
        }

        private class MessageCallback implements SingleResultCallback<ByteBuf> {
            private final MessageHeader messageHeader;

            MessageCallback(final MessageHeader messageHeader) {
                this.messageHeader = messageHeader;
            }

            @Override
            public void onResult(@Nullable final ByteBuf result, @Nullable final Throwable t) {
                if (t != null) {
                    callback.onResult(null, t);
                    return;
                }
                boolean releaseResult = true;
                assertNotNull(result);
                ResponseBuffers responseBuffers = null;
                Throwable bodyParsingFailure = null;
                // The uncompressed buffer is allocated by us and is not handed to ResponseBuffers until the
                // last statement of the try, so it must be released if anything fails beforehand.
                ByteBuf uncompressedBuffer = null;
                try {
                    ReplyHeader replyHeader;
                    ByteBuf responseBuffer;
                    if (messageHeader.getOpCode() == OP_COMPRESSED.getValue()) {
                        try {
                            CompressedHeader compressedHeader = new CompressedHeader(result, messageHeader);
                            Compressor compressor = getCompressor(compressedHeader);
                            uncompressedBuffer = getBuffer(compressedHeader.getUncompressedSize());
                            compressor.uncompress(result, uncompressedBuffer);

                            uncompressedBuffer.flip();
                            replyHeader = new ReplyHeader(uncompressedBuffer, compressedHeader);
                            responseBuffer = uncompressedBuffer;
                        } finally {
                            releaseResult = false;
                            result.release();
                        }
                    } else {
                        replyHeader = new ReplyHeader(result, messageHeader);
                        responseBuffer = result;
                        releaseResult = false;
                    }
                    // Must be the last statement in the try: ResponseBuffers now owns responseBuffer, so
                    // nothing that could throw may follow it, or the buffer would leak (it is not released below).
                    responseBuffers = new ResponseBuffers(replyHeader, responseBuffer);
                } catch (Throwable localThrowable) {
                    if (uncompressedBuffer != null) {
                        uncompressedBuffer.release();
                    }
                    bodyParsingFailure = localThrowable;
                } finally {
                    if (releaseResult) {
                        result.release();
                    }
                }
                if (bodyParsingFailure != null) {
                    // bug: parse failure delivered raw; sync wraps a non-MongoException (BufferUnderflowException
                    // or BufferOverflowException on inconsistent sizes) via translateReadException
                    close();
                    callback.onResult(null, bodyParsingFailure);
                    return;
                }
                callback.onResult(responseBuffers, null);
            }
        }
    }

    private static final StructuredLogger COMMAND_PROTOCOL_LOGGER = new StructuredLogger("protocol.command");

    private boolean isLoggingCommandNeeded() {
        boolean listensOrLogs = commandListener != null || COMMAND_PROTOCOL_LOGGER.isRequired(DEBUG, getClusterId());
        return recordEverything || (!isMonitoringConnection && opened() && authenticated.get() && listensOrLogs);
    }

    private ClusterId getClusterId() {
        return description.getConnectionId().getServerId().getClusterId();
    }

}
