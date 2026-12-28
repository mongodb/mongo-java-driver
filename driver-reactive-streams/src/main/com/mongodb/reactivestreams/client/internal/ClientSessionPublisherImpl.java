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

package com.mongodb.reactivestreams.client.internal;

import com.mongodb.ClientSessionOptions;
import com.mongodb.FeatureHandle;
import com.mongodb.MongoClientException;
import com.mongodb.MongoException;
import com.mongodb.MongoInternalException;
import com.mongodb.ReadConcern;
import com.mongodb.TransactionOptions;
import com.mongodb.WriteConcern;
import com.mongodb.internal.TimeoutContext;
import com.mongodb.internal.observability.micrometer.TracingManager;
import com.mongodb.internal.observability.micrometer.TransactionSpan;
import com.mongodb.internal.operation.AbortTransactionOperation;
import com.mongodb.internal.operation.CommitTransactionOperation;
import com.mongodb.internal.operation.ReadOperation;
import com.mongodb.internal.operation.WriteConcernHelper;
import com.mongodb.internal.operation.WriteOperation;
import com.mongodb.internal.session.BaseClientSessionImpl;
import com.mongodb.internal.session.ServerSessionPool;
import com.mongodb.internal.telemetry.TelemetryStore;
import com.mongodb.lang.Nullable;
import com.mongodb.reactivestreams.client.ClientSession;
import org.reactivestreams.Publisher;
import reactor.core.publisher.Mono;
import reactor.core.publisher.MonoSink;

import static com.mongodb.MongoException.TRANSIENT_TRANSACTION_ERROR_LABEL;
import static com.mongodb.MongoException.UNKNOWN_TRANSACTION_COMMIT_RESULT_LABEL;
import static com.mongodb.assertions.Assertions.assertFalse;
import static com.mongodb.assertions.Assertions.assertNotNull;
import static com.mongodb.assertions.Assertions.assertTrue;
import static com.mongodb.assertions.Assertions.isTrue;
import static com.mongodb.assertions.Assertions.notNull;

final class ClientSessionPublisherImpl extends BaseClientSessionImpl implements ClientSession {

    private final OperationExecutor executor;
    private final TracingManager tracingManager;
    // The handle of the client store. The session only marks it used. It registers nothing and appends nothing.
    private final FeatureHandle coreTxnFeature;
    @Nullable
    private final Integer maxAdaptiveRetriesSetting;
    private TransactionState transactionState = TransactionState.NONE;
    private boolean messageSentInCurrentTransaction;
    private boolean commitInProgress;
    private TransactionOptions transactionOptions;
    @Nullable
    private TransactionSpan transactionSpan;


    ClientSessionPublisherImpl(final ServerSessionPool serverSessionPool, final MongoClientImpl mongoClient,
            final ClientSessionOptions options, final OperationExecutor executor, final TracingManager tracingManager,
            final TelemetryStore telemetryStore) {
        super(serverSessionPool, mongoClient, options);
        this.executor = executor;
        this.tracingManager = tracingManager;
        maxAdaptiveRetriesSetting = mongoClient.getSettings().getMaxAdaptiveRetries();
        this.coreTxnFeature = telemetryStore.coreTxnFeature();
    }

    @Override
    public boolean hasActiveTransaction() {
        return transactionState == TransactionState.IN || (transactionState == TransactionState.COMMITTED && commitInProgress);
    }

    @Override
    public boolean notifyMessageSent() {
        if (hasActiveTransaction()) {
            boolean firstMessageInCurrentTransaction = !messageSentInCurrentTransaction;
            messageSentInCurrentTransaction = true;
            OverloadRetryPolicyState.CommandExecutionScoped overloadRetryPolicyState = getOverloadRetryPolicyState().getCommandExecutionScoped();
            return overloadRetryPolicyState == null
                    ? firstMessageInCurrentTransaction
                    : overloadRetryPolicyState.notifyMessageSent(firstMessageInCurrentTransaction);
        } else {
            if (transactionState == TransactionState.COMMITTED || transactionState == TransactionState.ABORTED) {
                cleanupTransaction(TransactionState.NONE);
            }
            return false;
        }
    }

    @Override
    public void notifyOperationInitiated(final Object operation) {
        assertTrue(operation instanceof ReadOperation || operation instanceof WriteOperation);
        if (!(hasActiveTransaction() || operation instanceof CommitTransactionOperation)) {
            assertTrue(getPinnedServerAddress() == null
                    || (transactionState != TransactionState.ABORTED && transactionState != TransactionState.NONE));
            clearTransactionContext();
        }
    }

    @Override
    public TransactionOptions getTransactionOptions() {
        isTrue("in transaction", transactionState == TransactionState.IN || transactionState == TransactionState.COMMITTED);
        return transactionOptions;
    }

    @Override
    public void startTransaction() {
        startTransaction(TransactionOptions.builder().build());
    }

    @Override
    public void startTransaction(final TransactionOptions transactionOptions) {
        coreTxnFeature.used();
        notNull("transactionOptions", transactionOptions);

        Boolean snapshot = getOptions().isSnapshot();
        if (snapshot != null && snapshot) {
            throw new IllegalArgumentException("Transactions are not supported in snapshot sessions");
        }
        if (transactionState == TransactionState.IN) {
            throw new IllegalStateException("Transaction already in progress");
        }
        if (transactionState == TransactionState.COMMITTED) {
            cleanupTransaction(TransactionState.IN);
        } else {
            transactionState = TransactionState.IN;
        }
        getServerSession().advanceTransactionNumber();
        this.transactionOptions = TransactionOptions.merge(transactionOptions, getOptions().getDefaultTransactionOptions());

        TimeoutContext timeoutContext = createTimeoutContext();
        WriteConcern writeConcern = getWriteConcern(timeoutContext);
        if (writeConcern == null) {
            throw new MongoInternalException("Invariant violated. Transaction options write concern can not be null");
        }
        if (!writeConcern.isAcknowledged()) {
            throw new MongoClientException("Transactions do not support unacknowledged write concern");
        }

        if (tracingManager.isEnabled()) {
            transactionSpan = new TransactionSpan(tracingManager);
        }
        clearTransactionContext();
        setTimeoutContext(timeoutContext);
    }

    @Nullable
    private WriteConcern getWriteConcern(@Nullable final TimeoutContext timeoutContext) {
        WriteConcern writeConcern = transactionOptions.getWriteConcern();
        if (hasTimeoutMS(timeoutContext) && hasWTimeoutMS(writeConcern)) {
            return WriteConcernHelper.cloneWithoutTimeout(writeConcern);
        }
        return writeConcern;
    }

    @Override
    public Publisher<Void> commitTransaction() {
        return Mono.defer(() -> {
            if (transactionState == TransactionState.ABORTED) {
                return Mono.error(new IllegalStateException("Cannot call commitTransaction after calling abortTransaction"));
            }
            if (transactionState == TransactionState.NONE) {
                return Mono.error(new IllegalStateException("There is no transaction started"));
            }
            if (!messageSentInCurrentTransaction) {
                transactionState = TransactionState.COMMITTED;
                commitInProgress = false;
                if (transactionSpan != null) {
                    transactionSpan.finalizeTransactionSpan(TransactionState.COMMITTED.name());
                }
                return Mono.create(MonoSink::success);
            } else {
                ReadConcern readConcern = transactionOptions.getReadConcern();
                if (readConcern == null) {
                    return Mono.error(new MongoInternalException("Invariant violated. Transaction options read concern can not be null"));
                }
                boolean alreadyCommitted = commitInProgress || transactionState == TransactionState.COMMITTED;
                if (!alreadyCommitted) {
                    getOverloadRetryPolicyState().openCommitScope();
                }
                commitInProgress = true;
                resetTimeout();
                TimeoutContext timeoutContext = getTimeoutContext();
                WriteConcern writeConcern = assertNotNull(getWriteConcern(timeoutContext));
                return executor
                        .execute(
                                new CommitTransactionOperation(writeConcern, maxAdaptiveRetriesSetting, alreadyCommitted)
                                        .recoveryToken(getRecoveryToken()), readConcern, this)
                        .doOnTerminate(() -> {
                            transactionState = TransactionState.COMMITTED;
                            commitInProgress = false;
                        })
                        .doOnError(MongoException.class, e -> {
                            clearTransactionContextOnError(e);
                            if (transactionSpan != null) {
                                transactionSpan.handleTransactionSpanError(e);
                            }
                        })
                        .doOnSuccess(v -> {
                            if (transactionSpan != null) {
                                transactionSpan.finalizeTransactionSpan(TransactionState.COMMITTED.name());
                            }
                        });
            }
        });
    }


    @Override
    public Publisher<Void> abortTransaction() {
        return Mono.defer(() -> {
            if (transactionState == TransactionState.ABORTED) {
                throw new IllegalStateException("Cannot call abortTransaction twice");
            }
            if (transactionState == TransactionState.COMMITTED) {
                throw new IllegalStateException("Cannot call abortTransaction after calling commitTransaction");
            }
            if (transactionState == TransactionState.NONE) {
                throw new IllegalStateException("There is no transaction started");
            }
            if (!messageSentInCurrentTransaction) {
                cleanupTransaction(TransactionState.ABORTED);
                if (transactionSpan != null) {
                    transactionSpan.finalizeTransactionSpan(TransactionState.ABORTED.name());
                }
                return Mono.create(MonoSink::success);
            } else {
                ReadConcern readConcern = transactionOptions.getReadConcern();
                if (readConcern == null) {
                    throw new MongoInternalException("Invariant violated. Transaction options read concern can not be null");
                }

                resetTimeout();
                TimeoutContext timeoutContext = getTimeoutContext();
                WriteConcern writeConcern = assertNotNull(getWriteConcern(timeoutContext));
                return executor
                        .execute(new AbortTransactionOperation(writeConcern, maxAdaptiveRetriesSetting)
                                .recoveryToken(getRecoveryToken()), readConcern, this)
                        .onErrorResume(Exception.class, e ->
                                // ignore exceptions from abort
                                Mono.empty())
                        .doOnTerminate(() -> {
                            clearTransactionContext();
                            cleanupTransaction(TransactionState.ABORTED);
                            if (transactionSpan != null) {
                                transactionSpan.finalizeTransactionSpan(TransactionState.ABORTED.name());
                            }
                        });
            }
        });
    }

    private void clearTransactionContextOnError(final MongoException e) {
        if (e.hasErrorLabel(TRANSIENT_TRANSACTION_ERROR_LABEL) || e.hasErrorLabel(UNKNOWN_TRANSACTION_COMMIT_RESULT_LABEL)) {
            clearTransactionContext();
        }
    }

    @Override
    @Nullable
    public TransactionSpan getTransactionSpan() {
        return transactionSpan;
    }

    @Override
    public void close() {
        if (transactionState == TransactionState.IN) {
            Mono.from(abortTransaction()).doFinally(it -> super.close()).subscribe();
        } else {
            super.close();
        }
    }

    private void cleanupTransaction(final TransactionState nextState) {
        messageSentInCurrentTransaction = false;
        transactionOptions = null;
        assertFalse(nextState == TransactionState.COMMITTED);
        transactionState = nextState;
        getOverloadRetryPolicyState().closeCommitScope();
        setTimeoutContext(null);
    }

    private TimeoutContext createTimeoutContext() {
        return new TimeoutContext(getTimeoutSettings(transactionOptions, executor.getTimeoutSettings()));
    }
}
