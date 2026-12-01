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

import com.mongodb.Function;
import com.mongodb.MongoException;
import com.mongodb.ReadPreference;
import com.mongodb.assertions.Assertions;
import com.mongodb.client.cursor.TimeoutMode;
import com.mongodb.connection.ConnectionDescription;
import com.mongodb.connection.ServerDescription;
import com.mongodb.internal.TimeoutContext;
import com.mongodb.internal.async.AsyncBatchCursor;
import com.mongodb.internal.async.MutableValue;
import com.mongodb.internal.async.SingleResultCallback;
import com.mongodb.internal.async.function.AsyncCallbackFunction;
import com.mongodb.internal.async.function.AsyncCallbackSupplier;
import com.mongodb.internal.async.function.AsyncCallbackTriFunction;
import com.mongodb.internal.async.function.RetryControl;
import com.mongodb.internal.async.function.RetryingAsyncCallbackSupplier;
import com.mongodb.internal.binding.AsyncConnectionSource;
import com.mongodb.internal.binding.AsyncReadBinding;
import com.mongodb.internal.binding.AsyncWriteBinding;
import com.mongodb.internal.binding.ReferenceCounted;
import com.mongodb.internal.connection.AsyncConnection;
import com.mongodb.internal.connection.OperationContext;
import com.mongodb.internal.session.SessionContext;
import com.mongodb.internal.validator.NoOpFieldNameValidator;
import com.mongodb.lang.Nullable;
import org.bson.BsonDocument;
import org.bson.BsonValue;
import org.bson.FieldNameValidator;
import org.bson.codecs.BsonDocumentCodec;
import org.bson.codecs.Decoder;

import java.util.Collections;
import java.util.List;

import static com.mongodb.assertions.Assertions.assertFalse;
import static com.mongodb.assertions.Assertions.assertNotNull;
import static com.mongodb.internal.async.AsyncRunnable.beginAsync;
import static com.mongodb.internal.async.ErrorHandlingResultCallback.errorHandlingCallback;
import static com.mongodb.internal.operation.CommandOperationHelper.CommandCreator;
import static com.mongodb.internal.operation.CommandOperationHelper.createSpecRetryControl;
import static com.mongodb.internal.operation.CommandOperationHelper.transformWriteException;
import static com.mongodb.internal.operation.CommandOperationHelper.isWriteRetryRequirementsMet;
import static com.mongodb.internal.operation.WriteConcernHelper.throwOnWriteConcernError;

final class AsyncOperationHelper {

    interface AsyncCallableWithConnection {
        void call(@Nullable AsyncConnection connection, OperationContext operationContext, @Nullable Throwable t);
    }

    interface AsyncCallableConnectionWithCallback<T> {
        void call(AsyncConnection connection, SingleResultCallback<T> callback);
    }

    interface AsyncCallableWithSource {
        void call(@Nullable AsyncConnectionSource source, @Nullable Throwable t);
    }

    interface CommandWriteTransformerAsync<T, R> {
        @Nullable
        R apply(T t, AsyncConnection connection);
    }

    interface CommandReadTransformerAsync<T, R> {
        @Nullable
        R apply(T t, AsyncConnectionSource source, AsyncConnection connection, OperationContext operationContext);
    }


    static void withAsyncReadConnectionSource(final AsyncReadBinding binding, final OperationContext operationContext,
                                              final AsyncCallableWithSource callable) {
        binding.getReadConnectionSource(operationContext,
                errorHandlingCallback(new AsyncCallableWithSourceCallback(callable), OperationHelper.LOGGER));
    }

    static void withAsyncConnection(final AsyncWriteBinding binding,
                                    final OperationContext originalOperationContext,
                                    final AsyncCallableWithConnection callable) {
        OperationContext serverSelectionOperationContext = originalOperationContext.withOverride(TimeoutContext::withComputedServerSelectionTimeout);
        binding.getWriteConnectionSource(
                serverSelectionOperationContext,
                errorHandlingCallback(
                        new AsyncCallableWithConnectionCallback(callable, serverSelectionOperationContext, originalOperationContext),
                        OperationHelper.LOGGER));
    }

    /**
     * @see #withAsyncSuppliedResource(AsyncCallbackFunction, boolean, OperationContext, SingleResultCallback, AsyncCallbackFunction)
     */
    static <R> void withAsyncSourceAndConnection(
            final AsyncCallbackFunction<OperationContext, AsyncConnectionSource> sourceAsyncFunction,
            final boolean wrapConnectionSourceException,
            final OperationContext operationContext,
            final SingleResultCallback<R> callback,
            final AsyncCallbackTriFunction<AsyncConnectionSource, AsyncConnection, OperationContext, R> asyncFunction) {
        SingleResultCallback<R> errorHandlingCallback = errorHandlingCallback(callback, OperationHelper.LOGGER);

        OperationContext serverSelectionOperationContext =
                operationContext.withOverride(TimeoutContext::withComputedServerSelectionTimeout);
        withAsyncSuppliedResource(
                sourceAsyncFunction,
                wrapConnectionSourceException,
                serverSelectionOperationContext,
                errorHandlingCallback,
                (source, sourceReleasingCallback) ->
                        withAsyncSuppliedResource(
                                source::getConnection,
                                wrapConnectionSourceException,
                                serverSelectionOperationContext.withMinRoundTripTime(source.getServerDescription()),
                                sourceReleasingCallback,
                                (connection, connectionAndSourceReleasingCallback) ->
                                        asyncFunction.apply(
                                                source,
                                                connection,
                                                operationContext.withMinRoundTripTime(source.getServerDescription()),
                                                connectionAndSourceReleasingCallback)));
    }


    static <R, T extends ReferenceCounted> void withAsyncSuppliedResource(final AsyncCallbackFunction<OperationContext, T> resourceSupplier,
                                                                          final boolean wrapSourceConnectionException,
                                                                          final OperationContext operationContext,
                                                                          final SingleResultCallback<R> callback,
                                                                          final AsyncCallbackFunction<T, R> function) {
        SingleResultCallback<R> errorHandlingCallback = errorHandlingCallback(callback, OperationHelper.LOGGER);
        resourceSupplier.apply(operationContext, (resource, supplierException) -> {
            if (supplierException != null) {
                if (wrapSourceConnectionException) {
                    supplierException = new OperationHelper.ResourceSupplierInternalException(supplierException);
                }
                errorHandlingCallback.onResult(null, supplierException);
            } else {
                Assertions.assertNotNull(resource);
                try {
                    AsyncCallbackSupplier<R> curriedFunction = c -> function.apply(resource, c);
                    curriedFunction.whenComplete(resource::release).get(errorHandlingCallback);
                } catch (Exception e) {
                    if (resource.getCount() > 0) {
                        resource.release();
                    }
                    errorHandlingCallback.onResult(null, e);
                }
            }
        });
    }

    static void withAsyncConnectionSource(final AsyncConnectionSource source,
                                          final AsyncCallableWithSource callable) {
        callable.call(source, null);
    }

    static <D, T> void executeRetryableReadAsync(
            final AsyncReadBinding binding,
            final OperationContext operationContext,
            final String database,
            final CommandCreator commandCreator,
            final Decoder<D> decoder,
            final CommandReadTransformerAsync<D, T> transformer,
            final boolean retryReadsSetting,
            @Nullable final Integer maxAdaptiveRetriesSetting,
            final SingleResultCallback<T> callback) {
        executeRetryableReadAsync(binding, operationContext, binding::getReadConnectionSource, database, commandCreator,
                                  decoder, transformer, retryReadsSetting, maxAdaptiveRetriesSetting, callback);
    }

    static <D, T> void executeRetryableReadAsync(
            final AsyncReadBinding binding,
            final OperationContext operationContext,
            final AsyncCallbackFunction<OperationContext, AsyncConnectionSource> sourceAsyncFunction,
            final String database,
            final CommandCreator commandCreator,
            final Decoder<D> decoder,
            final CommandReadTransformerAsync<D, T> transformer,
            final boolean retryReadsSetting,
            @Nullable final Integer maxAdaptiveRetriesSetting,
            final SingleResultCallback<T> callback) {
        executeRetryableReadAsync(binding, operationContext, sourceAsyncFunction, database, commandCreator, decoder, transformer,
                new SpecRetryPolicy.IndividualPolicies(retryReadsSetting)
                        .includeRead(operationContext)
                        .includeOverload(maxAdaptiveRetriesSetting),
                callback);
    }

    static <D, T> void executeRetryableReadAsync(
            final AsyncReadBinding binding,
            final OperationContext operationContext,
            final String database,
            final CommandCreator commandCreator,
            final Decoder<D> decoder,
            final CommandReadTransformerAsync<D, T> transformer,
            final SpecRetryPolicy.IndividualPolicies policies,
            final SingleResultCallback<T> callback) {
        executeRetryableReadAsync(binding, operationContext, binding::getReadConnectionSource, database, commandCreator,
                decoder, transformer, policies, callback);
    }

    static <D, T> void executeRetryableReadAsync(
            final AsyncReadBinding binding,
            final OperationContext operationContext,
            final AsyncCallbackFunction<OperationContext, AsyncConnectionSource> sourceAsyncFunction,
            final String database,
            final CommandCreator commandCreator,
            final Decoder<D> decoder,
            final CommandReadTransformerAsync<D, T> transformer,
            final SpecRetryPolicy.IndividualPolicies policies,
            final SingleResultCallback<T> callback) {
        RetryControl<SpecRetryPolicy> retryControl = createSpecRetryControl(policies, operationContext);
        binding.retain();
        AsyncCallbackSupplier<T> asyncRead = decorateWithRetriesAsync(retryControl, operationContext,
                (AsyncCallbackSupplier<T>) funcCallback ->
                        withAsyncSourceAndConnection(sourceAsyncFunction, false, operationContext, funcCallback,
                                (source, connection, operationContextWithMinRtt, releasingCallback) -> {
                                    createReadCommandAndExecuteAsync(retryControl, operationContextWithMinRtt, source, database,
                                                                     commandCreator, decoder, transformer, connection, releasingCallback);
                                })
        ).whenComplete(binding::release);
        asyncRead.get(errorHandlingCallback(callback, OperationHelper.LOGGER));
    }

    static <T> void executeCommandAsync(
            final AsyncWriteBinding binding,
            final OperationContext operationContext,
            final String database,
            final CommandCreator commandCreator,
            final CommandWriteTransformerAsync<BsonDocument, T> transformer,
            final SingleResultCallback<T> callback) {
        Assertions.notNull("binding", binding);
        withAsyncSourceAndConnection(
                binding::getWriteConnectionSource,
                false,
                operationContext,
                callback,
                (source, connection, operationContextWithMinRtt, releasingCallback) ->
                        executeCommandAsync(
                                binding,
                                operationContextWithMinRtt,
                                database,
                                commandCreator.create(
                                        operationContextWithMinRtt, source.getServerDescription(), connection.getDescription()),
                                connection,
                                transformer,
                                releasingCallback));
    }

    static <T> void executeCommandAsync(final AsyncWriteBinding binding,
            final OperationContext operationContext,
            final String database,
            final BsonDocument command,
            final AsyncConnection connection,
            final CommandWriteTransformerAsync<BsonDocument, T> transformer,
            final SingleResultCallback<T> callback) {
        Assertions.notNull("binding", binding);
        connection.commandAsync(database, command, NoOpFieldNameValidator.INSTANCE, ReadPreference.primary(), new BsonDocumentCodec(),
                operationContext, transformingWriteCallback(transformer, connection, callback));
    }

    /**
     * @param effectiveRetryWritesSetting See {@link SpecRetryPolicy}.
     */
    static <T, R> void executeRetryableWriteAsync(
            final AsyncWriteBinding binding,
            final OperationContext operationContext,
            final String database,
            @Nullable final ReadPreference readPreference,
            final FieldNameValidator fieldNameValidator,
            final Decoder<T> commandResultDecoder,
            final CommandCreator commandCreator,
            final CommandWriteTransformerAsync<T, R> transformer,
            final Function<BsonDocument, BsonDocument> retryCommandModifier,
            final boolean effectiveRetryWritesSetting,
            @Nullable final Integer maxAdaptiveRetriesSetting,
            final SingleResultCallback<R> callback) {
        beginAsync().<R>thenSupply(c -> {
            binding.retain();
            MutableValue<BsonDocument> command = new MutableValue<>();
            RetryControl<SpecRetryPolicy> retryControl = createSpecRetryControl(
                    new SpecRetryPolicy.IndividualPolicies(effectiveRetryWritesSetting).includeWrite().includeOverload(maxAdaptiveRetriesSetting),
                    operationContext);
            AsyncCallbackSupplier<R> retryingWrite = decorateWithRetriesAsync(retryControl, operationContext, supplierCallback -> {
                beginAsync().<R>thenSupply(withSourceAndConnectionCallback -> {
                    boolean firstAttempt = retryControl.isFirstAttempt();
                    SessionContext sessionContext = operationContext.getSessionContext();
                    if (!firstAttempt && sessionContext.hasActiveTransaction()) {
                        sessionContext.clearTransactionContext();
                    }
                    withAsyncSourceAndConnection(binding::getWriteConnectionSource, true, operationContext, withSourceAndConnectionCallback,
                            (source, connection, operationContextWithMinRtt, functionCallback) -> {
                                beginAsync().<T>thenSupply(executeCommandCallback -> {
                                    ConnectionDescription connectionDescription = connection.getDescription();
                                    retryControl.breakAndThrowIfRetryAnd(() -> retryControl.getPolicy().shouldBreakWriteRetryLoop(connectionDescription));
                                    if (command.getNullable() == null) {
                                        command.set(commandCreator.create(operationContextWithMinRtt, source.getServerDescription(), connectionDescription));
                                    } else {
                                        assertFalse(firstAttempt);
                                        command.set(retryCommandModifier.apply(command.get()));
                                    }
                                    retryControl.getPolicy()
                                            .onCommand(() -> command.get().getFirstKey())
                                            .onWriteRetryRequirements(isWriteRetryRequirementsMet(command.get()), connectionDescription);
                                    connection.commandAsync(database, command.get(), fieldNameValidator, readPreference,
                                            commandResultDecoder, operationContextWithMinRtt, executeCommandCallback);
                                }).<R>thenApply((result, transformResultCallback) -> {
                                    transformResultCallback.complete(transformer.apply(assertNotNull(result), connection));
                                }).finish(functionCallback);
                            });
                }).finish(supplierCallback);
            });
            beginAsync().<R>thenSupply(retryingWriteCallback -> {
                retryingWrite.get(retryingWriteCallback);
            }).onErrorIf(e -> e instanceof MongoException, (e, onErrorCallback) -> {
                throw transformWriteException((MongoException) e);
            }).finish(c);
        }).thenAlwaysRunAndFinish(binding::release, callback);
    }

    static <D, T> void createReadCommandAndExecuteAsync(
            final RetryControl<SpecRetryPolicy> retryControl,
            final OperationContext operationContext,
            final AsyncConnectionSource source,
            final String database,
            final CommandCreator commandCreator,
            final Decoder<D> decoder,
            final CommandReadTransformerAsync<D, T> transformer,
            final AsyncConnection connection,
            final SingleResultCallback<T> callback) {
        BsonDocument command;
        try {
            command = commandCreator.create(operationContext, source.getServerDescription(), connection.getDescription());
            retryControl.getPolicy().onCommand(command::getFirstKey);
        } catch (IllegalArgumentException e) {
            callback.onResult(null, e);
            return;
        }
        connection.commandAsync(database, command, NoOpFieldNameValidator.INSTANCE, source.getReadPreference(), decoder,
                operationContext, transformingReadCallback(transformer, source, connection, operationContext, callback));
    }

    static <R> AsyncCallbackSupplier<R> decorateWithRetriesAsync(
            final RetryControl<SpecRetryPolicy> retryControl,
            final OperationContext operationContext,
            final AsyncCallbackSupplier<R> supplier) {
        return (callback) -> {
            beginAsync().<R>thenSupply(c -> {
                new RetryingAsyncCallbackSupplier<R>(operationContext.getClientExecutor(), retryControl, supplierCallback -> {
                    retryControl.getPolicy().onAttemptStart(retryControl, operationContext);
                    supplier.get(supplierCallback);
                }).get(c);
            }).thenAlwaysRunAndFinish(() -> retryControl.getPolicy().onLastAttemptCompletion(), callback);
        };
    }

    static CommandWriteTransformerAsync<BsonDocument, Void> writeConcernErrorTransformerAsync(final TimeoutContext timeoutContext) {
        return (result, connection) -> {
            assertNotNull(result);
            throwOnWriteConcernError(result, connection.getDescription().getServerAddress(),
                    connection.getDescription().getMaxWireVersion(),
                    timeoutContext);
            return null;
        };
    }

    static <T> CommandReadTransformerAsync<BsonDocument, AsyncBatchCursor<T>> asyncSingleBatchCursorTransformer(final String fieldName) {
        return (result, source, connection, operationContext) ->
                new AsyncSingleBatchCursor<>(BsonDocumentWrapperHelper.toList(result, fieldName), 0);
    }

    static <T> AsyncBatchCursor<T> cursorDocumentToAsyncBatchCursor(final TimeoutMode timeoutMode,
                                                                    final BsonDocument cursorDocument,
                                                                    final int batchSize,
                                                                    final Decoder<T> decoder,
                                                                    @Nullable final BsonValue comment,
                                                                    final AsyncConnectionSource source,
                                                                    final AsyncConnection connection,
                                                                    final OperationContext operationContext,
                                                                    final boolean retryReads,
                                                                    @Nullable final Integer maxAdaptiveRetriesSetting) {
        return cursorDocumentToAsyncBatchCursor(timeoutMode, cursorDocument, batchSize, decoder, comment, source, connection,
                operationContext, retryReads, maxAdaptiveRetriesSetting, false);
    }

    /**
     * @param iteratedByOperation whether the operation creating the cursor iterates it to produce its own result, without
     *                            exposing it to the caller
     */
    static <T> AsyncBatchCursor<T> cursorDocumentToAsyncBatchCursor(final TimeoutMode timeoutMode,
                                                                    final BsonDocument cursorDocument,
                                                                    final int batchSize,
                                                                    final Decoder<T> decoder,
                                                                    @Nullable final BsonValue comment,
                                                                    final AsyncConnectionSource source,
                                                                    final AsyncConnection connection,
                                                                    final OperationContext operationContext,
                                                                    final boolean retryReads,
                                                                    @Nullable final Integer maxAdaptiveRetriesSetting,
                                                                    final boolean iteratedByOperation) {
        return new AsyncCommandBatchCursor<>(timeoutMode, 0, operationContext, new AsyncCommandCursor<>(
                cursorDocument, batchSize, decoder, comment, source, connection, retryReads, maxAdaptiveRetriesSetting,
                iteratedByOperation
        ));
    }

    static <T> SingleResultCallback<T> releasingCallback(final SingleResultCallback<T> wrapped, final AsyncConnection connection) {
        return new ReferenceCountedReleasingWrappedCallback<>(wrapped, Collections.singletonList(connection));
    }

    private static <T, R> SingleResultCallback<T> transformingWriteCallback(final CommandWriteTransformerAsync<T, R> transformer,
            final AsyncConnection connection, final SingleResultCallback<R> callback) {
        return (result, t) -> {
            if (t != null) {
                callback.onResult(null, t);
            } else {
                R transformedResult;
                try {
                    transformedResult = transformer.apply(assertNotNull(result), connection);
                } catch (Throwable e) {
                    callback.onResult(null, e);
                    return;
                }
                callback.onResult(transformedResult, null);
            }
        };
    }


    private static class AsyncCallableWithConnectionCallback implements SingleResultCallback<AsyncConnectionSource> {
        private final AsyncCallableWithConnection callable;
        private final OperationContext serverSelectionOperationContext;
        private final OperationContext originalOperationContext;

        AsyncCallableWithConnectionCallback(final AsyncCallableWithConnection callable,
                                            final OperationContext serverSelectionOperationContext,
                                            final OperationContext originalOperationContext) {
            this.callable = callable;
            this.serverSelectionOperationContext = serverSelectionOperationContext;
            this.originalOperationContext = originalOperationContext;
        }

        @Override
        public void onResult(@Nullable final AsyncConnectionSource source, @Nullable final Throwable t) {
            if (t != null) {
                callable.call(null, originalOperationContext, t);
            } else {
                withAsyncConnectionSourceCallableConnection(assertNotNull(source));
            }
        }

        void withAsyncConnectionSourceCallableConnection(final AsyncConnectionSource source) {
            source.getConnection(serverSelectionOperationContext, (connection, t) -> {
                source.release();
                ServerDescription serverDescription = source.getServerDescription();
                if (t != null) {
                    callable.call(null, originalOperationContext.withMinRoundTripTime(serverDescription), t);
                } else {
                    callable.call(connection, originalOperationContext.withMinRoundTripTime(serverDescription), null);
                }
            });
        }
    }

    private static class AsyncCallableWithSourceCallback implements SingleResultCallback<AsyncConnectionSource> {
        private final AsyncCallableWithSource callable;

        AsyncCallableWithSourceCallback(final AsyncCallableWithSource callable) {
            this.callable = callable;
        }

        @Override
        public void onResult(@Nullable final AsyncConnectionSource source, @Nullable final Throwable t) {
            if (t != null) {
                callable.call(null, t);
            } else {
                withAsyncConnectionSource(Assertions.assertNotNull(source), callable);
            }
        }
    }

    private static class ReferenceCountedReleasingWrappedCallback<T> implements SingleResultCallback<T> {
        private final SingleResultCallback<T> wrapped;
        private final List<? extends ReferenceCounted> referenceCounted;

        ReferenceCountedReleasingWrappedCallback(final SingleResultCallback<T> wrapped,
                final List<? extends ReferenceCounted> referenceCounted) {
            this.wrapped = wrapped;
            this.referenceCounted = Assertions.notNull("referenceCounted", referenceCounted);
        }

        @Override
        public void onResult(@Nullable final T result, @Nullable final Throwable t) {
            for (ReferenceCounted cur : referenceCounted) {
                if (cur != null) {
                    cur.release();
                }
            }
            wrapped.onResult(result, t);
        }
    }

    private static <T, R> SingleResultCallback<T> transformingReadCallback(final CommandReadTransformerAsync<T, R> transformer,
            final AsyncConnectionSource source, final AsyncConnection connection, final OperationContext operationContext, final SingleResultCallback<R> callback) {
        return (result, t) -> {
            if (t != null) {
                callback.onResult(null, t);
            } else {
                R transformedResult;
                try {
                    transformedResult = transformer.apply(assertNotNull(result), source, connection, operationContext);
                } catch (Throwable e) {
                    callback.onResult(null, e);
                    return;
                }
                callback.onResult(transformedResult, null);
            }
        };
    }

    private AsyncOperationHelper() {
    }
}
