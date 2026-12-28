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

import com.mongodb.AutoEncryptionSettings;
import com.mongodb.ClientSessionOptions;
import com.mongodb.ContextProvider;
import com.mongodb.MongoClientSettings;
import com.mongodb.MongoDriverInformation;
import com.mongodb.ReadConcern;
import com.mongodb.ReadPreference;
import com.mongodb.WriteConcern;
import com.mongodb.client.model.bulk.ClientBulkWriteOptions;
import com.mongodb.client.model.bulk.ClientBulkWriteResult;
import com.mongodb.client.model.bulk.ClientNamespacedWriteModel;
import com.mongodb.connection.ClusterDescription;
import com.mongodb.internal.TimeoutSettings;
import com.mongodb.internal.VisibleForTesting;
import com.mongodb.internal.connection.ClientMetadata;
import com.mongodb.internal.connection.Cluster;
import com.mongodb.internal.connection.StreamFactoryFactory;
import com.mongodb.internal.diagnostics.logging.Logger;
import com.mongodb.internal.diagnostics.logging.Loggers;
import com.mongodb.internal.observability.micrometer.TracingManager;
import com.mongodb.internal.session.ServerSessionPool;
import com.mongodb.internal.telemetry.TelemetryCodecRegistry;
import com.mongodb.internal.telemetry.TelemetryStore;
import com.mongodb.internal.thread.AsyncClientExecutor;
import com.mongodb.lang.Nullable;
import com.mongodb.reactivestreams.client.ChangeStreamPublisher;
import com.mongodb.reactivestreams.client.ClientSession;
import com.mongodb.reactivestreams.client.ListDatabasesPublisher;
import com.mongodb.reactivestreams.client.MongoClient;
import com.mongodb.reactivestreams.client.MongoCluster;
import com.mongodb.reactivestreams.client.MongoDatabase;
import com.mongodb.reactivestreams.client.ReactiveContextProvider;
import com.mongodb.reactivestreams.client.internal.crypt.Crypt;
import com.mongodb.reactivestreams.client.internal.crypt.Crypts;
import org.bson.BsonDocument;
import org.bson.Document;
import org.bson.codecs.configuration.CodecRegistry;
import org.bson.conversions.Bson;
import org.reactivestreams.Publisher;

import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static com.mongodb.assertions.Assertions.notNull;
import static com.mongodb.internal.VisibleForTesting.AccessModifier.PRIVATE;
import static java.lang.String.format;


/**
 * The internal MongoClient implementation.
 *
 * <p>This class is not part of the public API and may be removed or changed at any time</p>
 */
public final class MongoClientImpl implements MongoClient {

    private static final Logger LOGGER = Loggers.getLogger("client");
    private final MongoClientSettings settings;
    private final StreamFactoryFactory streamFactoryFactory;
    private final AsyncClientExecutor clientExecutor;

    private final MongoClusterImpl delegate;
    private final AtomicBoolean closed;
    private final TelemetryStore telemetryStore;

    public MongoClientImpl(
            final Cluster cluster,
            final MongoDriverInformation mongoDriverInformation,
            final MongoClientSettings settings,
            final StreamFactoryFactory streamFactoryFactory,
            final AsyncClientExecutor clientExecutor) {
        this(cluster, mongoDriverInformation, settings, streamFactoryFactory, clientExecutor, null, TelemetryStore.NONE);
    }

    @VisibleForTesting(otherwise = PRIVATE)
    MongoClientImpl(
            final Cluster cluster,
            final MongoDriverInformation mongoDriverInformation,
            final MongoClientSettings settings,
            final StreamFactoryFactory streamFactoryFactory,
            final AsyncClientExecutor clientExecutor,
            @Nullable final OperationExecutor executor) {
        this(cluster, mongoDriverInformation, settings, streamFactoryFactory, clientExecutor, executor, TelemetryStore.NONE);
    }

    /**
     * Creates the client. The telemetry store must be the store that the cluster metadata holds.
     */
    MongoClientImpl(
            final Cluster cluster,
            final MongoDriverInformation mongoDriverInformation,
            final MongoClientSettings settings,
            final StreamFactoryFactory streamFactoryFactory,
            final AsyncClientExecutor clientExecutor,
            @Nullable final OperationExecutor executor,
            final TelemetryStore telemetryStore) {
        notNull("settings", settings);
        notNull("cluster", cluster);

        TracingManager tracingManager = new TracingManager(settings.getObservabilitySettings());
        TimeoutSettings timeoutSettings = TimeoutSettings.create(settings);
        ServerSessionPool serverSessionPool = new ServerSessionPool(cluster, clientExecutor, timeoutSettings, settings.getServerApi());
        ClientSessionHelper clientSessionHelper = new ClientSessionHelper(this, serverSessionPool, tracingManager);

        AutoEncryptionSettings autoEncryptSettings = settings.getAutoEncryptionSettings();
        Crypt crypt = autoEncryptSettings != null ? Crypts.createCrypt(settings, autoEncryptSettings) : null;
        ContextProvider contextProvider = settings.getContextProvider();
        if (contextProvider != null && !(contextProvider instanceof ReactiveContextProvider)) {
            throw new IllegalArgumentException("The contextProvider must be an instance of "
                    + ReactiveContextProvider.class.getName() + " when using the Reactive Streams driver");
        }
        OperationExecutor operationExecutor = executor != null ? executor
                : new OperationExecutorImpl(this, clientSessionHelper, timeoutSettings, (ReactiveContextProvider) contextProvider,
                tracingManager);
        this.telemetryStore = telemetryStore;
        MongoOperationPublisher<Document> mongoOperationPublisher = new MongoOperationPublisher<>(Document.class,
                TelemetryCodecRegistry.forClient(settings.getCodecRegistry(),
                        settings.getUuidRepresentation(), telemetryStore),
                settings.getReadPreference(),
                settings.getReadConcern(), settings.getWriteConcern(),
                settings.getRetryWrites(), settings.getRetryReads(), settings.getMaxAdaptiveRetries(),
                settings.getUuidRepresentation(),
                settings.getAutoEncryptionSettings(),
                timeoutSettings,
                operationExecutor);

        this.delegate = new MongoClusterImpl(cluster, crypt, operationExecutor, serverSessionPool, clientSessionHelper,
                mongoOperationPublisher);
        this.streamFactoryFactory = streamFactoryFactory;
        this.clientExecutor = clientExecutor;
        this.settings = settings;
        this.closed = new AtomicBoolean();

        BsonDocument clientMetadataDocument = delegate.getCluster().getClientMetadata().getBsonDocument();
        LOGGER.info(format("MongoClient with metadata %s created with settings %s", clientMetadataDocument.toJson(), settings));
    }

    Cluster getCluster() {
        return delegate.getCluster();
    }

    public ServerSessionPool getServerSessionPool() {
        return delegate.getServerSessionPool();
    }

    MongoOperationPublisher<Document> getMongoOperationPublisher() {
        return delegate.getMongoOperationPublisher();
    }

    @Nullable
    Crypt getCrypt() {
        return delegate.getCrypt();
    }

    public MongoClientSettings getSettings() {
        return settings;
    }

    @Override
    public void close() {
        if (!closed.getAndSet(true)) {
            Crypt crypt = getCrypt();
            if (crypt != null) {
                crypt.close();
            }
            getServerSessionPool().close();
            getCluster().close();
            //noinspection EmptyTryBlock
            try (AutoCloseable autoClosedStreamFactoryFactory = streamFactoryFactory;
                 AutoCloseable autoClosedClientExecutor = clientExecutor) {
                // `clientExecutor`, `streamFactoryFactory` must be the last resources closed,
                // with `streamFactoryFactory` being the very last.
            } catch (Exception e) {
                LOGGER.warn("Exception closing resource", e);
            }
        }
    }

    @Override
    public Publisher<String> listDatabaseNames() {
        return delegate.listDatabaseNames();
    }

    @Override
    public Publisher<String> listDatabaseNames(final ClientSession clientSession) {
        return delegate.listDatabaseNames(clientSession);
    }

    @Override
    public ListDatabasesPublisher<Document> listDatabases() {
        return delegate.listDatabases();
    }

    @Override
    public <TResult> ListDatabasesPublisher<TResult> listDatabases(final Class<TResult> clazz) {
        return delegate.listDatabases(clazz);
    }

    @Override
    public ListDatabasesPublisher<Document> listDatabases(final ClientSession clientSession) {
        return delegate.listDatabases(clientSession);
    }

    @Override
    public <TResult> ListDatabasesPublisher<TResult> listDatabases(final ClientSession clientSession, final Class<TResult> clazz) {
        return delegate.listDatabases(clientSession, clazz);
    }

    @Override
    public ChangeStreamPublisher<Document> watch() {
        return delegate.watch();
    }

    @Override
    public <TResult> ChangeStreamPublisher<TResult> watch(final Class<TResult> resultClass) {
        return delegate.watch(resultClass);
    }

    @Override
    public ChangeStreamPublisher<Document> watch(final List<? extends Bson> pipeline) {
        return delegate.watch(pipeline);
    }

    @Override
    public <TResult> ChangeStreamPublisher<TResult> watch(final List<? extends Bson> pipeline, final Class<TResult> resultClass) {
        return delegate.watch(pipeline, resultClass);
    }

    @Override
    public ChangeStreamPublisher<Document> watch(final ClientSession clientSession) {
        return delegate.watch(clientSession);
    }

    @Override
    public <TResult> ChangeStreamPublisher<TResult> watch(final ClientSession clientSession, final Class<TResult> resultClass) {
        return delegate.watch(clientSession, resultClass);
    }

    @Override
    public ChangeStreamPublisher<Document> watch(final ClientSession clientSession, final List<? extends Bson> pipeline) {
        return delegate.watch(clientSession, pipeline);
    }

    @Override
    public <TResult> ChangeStreamPublisher<TResult> watch(
            final ClientSession clientSession, final List<? extends Bson> pipeline, final Class<TResult> resultClass) {
        return delegate.watch(clientSession, pipeline, resultClass);
    }

    @Override
    public Publisher<ClientBulkWriteResult> bulkWrite(final List<? extends ClientNamespacedWriteModel> models) {
        return delegate.bulkWrite(models);
    }

    @Override
    public Publisher<ClientBulkWriteResult> bulkWrite(final List<? extends ClientNamespacedWriteModel> models,
                                                      final ClientBulkWriteOptions options) {
        return delegate.bulkWrite(models, options);
    }

    @Override
    public Publisher<ClientBulkWriteResult> bulkWrite(final ClientSession clientSession,
                                                      final List<? extends ClientNamespacedWriteModel> models) {
        return delegate.bulkWrite(clientSession, models);
    }

    @Override
    public Publisher<ClientBulkWriteResult> bulkWrite(final ClientSession clientSession,
                                                      final List<? extends ClientNamespacedWriteModel> models,
                                                      final ClientBulkWriteOptions options) {
        return delegate.bulkWrite(clientSession, models, options);
    }

    @Override
    public Publisher<ClientSession> startSession() {
        return delegate.startSession();
    }

    @Override
    public Publisher<ClientSession> startSession(final ClientSessionOptions options) {
        return delegate.startSession(options);
    }

    @Override
    public CodecRegistry getCodecRegistry() {
        return delegate.getCodecRegistry();
    }

    @Override
    public ReadPreference getReadPreference() {
        return delegate.getReadPreference();
    }

    @Override
    public WriteConcern getWriteConcern() {
        return delegate.getWriteConcern();
    }

    @Override
    public ReadConcern getReadConcern() {
        return delegate.getReadConcern();
    }

    @Override
    @Nullable
    public Long getTimeout(final TimeUnit timeUnit) {
        return delegate.getTimeout(timeUnit);
    }

    @Override
    public MongoCluster withCodecRegistry(final CodecRegistry codecRegistry) {
        return delegate.withCodecRegistry(codecRegistry);
    }

    @Override
    public MongoCluster withReadPreference(final ReadPreference readPreference) {
        return delegate.withReadPreference(readPreference);
    }

    @Override
    public MongoCluster withWriteConcern(final WriteConcern writeConcern) {
        return delegate.withWriteConcern(writeConcern);
    }

    @Override
    public MongoCluster withReadConcern(final ReadConcern readConcern) {
        return delegate.withReadConcern(readConcern);
    }

    @Override
    public MongoCluster withTimeout(final long timeout, final TimeUnit timeUnit) {
        return delegate.withTimeout(timeout, timeUnit);
    }

    @Override
    public MongoDatabase getDatabase(final String name) {
        return delegate.getDatabase(name);
    }

    TelemetryStore getTelemetryStore() {
        return telemetryStore;
    }

    @Override
    public ClusterDescription getClusterDescription() {
        return getCluster().getCurrentDescription();
    }

    @Override
    public void appendMetadata(final MongoDriverInformation mongoDriverInformation) {
        ClientMetadata clientMetadata = getCluster().getClientMetadata();
        // The log rides the change only. The telemetry components call appendMetadata once per component instance, so the calls are
        // rare but not once per process.
        if (clientMetadata.append(mongoDriverInformation)) {
            LOGGER.info(format("MongoClient metadata has been updated to %s", clientMetadata.getBsonDocument()));
        }
    }

    public AsyncClientExecutor getClientExecutor() {
        return clientExecutor;
    }
}
