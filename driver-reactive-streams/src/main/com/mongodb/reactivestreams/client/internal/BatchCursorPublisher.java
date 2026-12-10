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

import com.mongodb.MongoNamespace;
import com.mongodb.ReadPreference;
import com.mongodb.client.cursor.TimeoutMode;
import com.mongodb.internal.TimeoutSettings;
import com.mongodb.internal.VisibleForTesting;
import com.mongodb.internal.async.AsyncBatchCursor;
import com.mongodb.internal.operation.Operations;
import com.mongodb.internal.operation.ReadOperation;
import com.mongodb.internal.operation.ReadOperationCursor;
import com.mongodb.lang.Nullable;
import com.mongodb.reactivestreams.client.ClientSession;
import org.bson.Document;
import org.bson.codecs.configuration.CodecRegistry;
import org.reactivestreams.Publisher;
import org.reactivestreams.Subscriber;
import reactor.core.publisher.Mono;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Supplier;

import static com.mongodb.assertions.Assertions.assertNotNull;
import static com.mongodb.assertions.Assertions.isTrueArgument;
import static com.mongodb.assertions.Assertions.notNull;

@VisibleForTesting(otherwise = VisibleForTesting.AccessModifier.PROTECTED)
public abstract class BatchCursorPublisher<T> implements Publisher<T> {
    @Nullable
    private final ClientSession clientSession;
    private final MongoOperationPublisher<T> mongoOperationPublisher;
    @Nullable
    private Integer batchSize;
    @Nullable
    private TimeoutMode timeoutMode;
    private final Document overridingCommandOptions;

    BatchCursorPublisher(@Nullable final ClientSession clientSession, final MongoOperationPublisher<T> mongoOperationPublisher) {
        this.clientSession = clientSession;
        this.mongoOperationPublisher = notNull("mongoOperationPublisher", mongoOperationPublisher);
        overridingCommandOptions = new Document();
    }

    abstract ReadOperationCursor<T> asReadOperation(int initialBatchSize);
    abstract Function<Operations<?>, TimeoutSettings> getTimeoutSettings();

    ReadOperationCursor<T> asReadOperationFirst() {
        return asReadOperation(1);
    }

    @Nullable
    ClientSession getClientSession() {
        return clientSession;
    }

    MongoOperationPublisher<T> getMongoOperationPublisher() {
        return mongoOperationPublisher;
    }

    Operations<T> getOperations() {
        return mongoOperationPublisher.getOperations();
    }

    MongoNamespace getNamespace() {
        return assertNotNull(mongoOperationPublisher.getNamespace());
    }

    ReadPreference getReadPreference() {
        return mongoOperationPublisher.getReadPreference();
    }

    CodecRegistry getCodecRegistry() {
        return mongoOperationPublisher.getCodecRegistry();
    }

    Class<T> getDocumentClass() {
        return mongoOperationPublisher.getDocumentClass();
    }


    @Nullable
    public Integer getBatchSize() {
        return batchSize;
    }

    public Publisher<T> batchSize(final int batchSize) {
        this.batchSize = batchSize;
        return this;
    }

    public Publisher<T> timeoutMode(final TimeoutMode timeoutMode) {
        if (mongoOperationPublisher.getTimeoutSettings().getTimeoutMS() == null) {
            throw new IllegalArgumentException("TimeoutMode requires timeoutMS to be set.");
        }
        this.timeoutMode = timeoutMode;
        return this;
    }

    @Nullable
    public TimeoutMode getTimeoutMode() {
        return timeoutMode;
    }

    public Publisher<T> first() {
        return Mono.create(sink -> {
            AtomicBoolean cancelled = new AtomicBoolean();
            AtomicReference<BatchCursor<T>> cursor = new AtomicReference<>();
            sink.onCancel(() -> {
                cancelled.set(true);
                BatchCursor<T> batchCursor = cursor.get();
                if (batchCursor != null) {
                    batchCursor.close();
                }
            });
            // Not cancelled with the sink, so that a cursor created after a cancellation is still received and closed
            batchCursor(this::asReadOperationFirst)
                    .contextWrite(sink.contextView())
                    .subscribe(batchCursor -> {
                        cursor.set(batchCursor);
                        if (cancelled.get()) {
                            batchCursor.close();
                            return;
                        }
                        batchCursor.setBatchSize(1);
                        Mono.from(batchCursor.next())
                                .contextWrite(sink.contextView())
                                .doOnTerminate(batchCursor::close)
                                .subscribe(results -> {
                                    if (results == null || results.isEmpty()) {
                                        sink.success();
                                    } else {
                                        sink.success(results.get(0));
                                    }
                                }, sink::error, sink::success);
                    }, sink::error, () -> {
                        if (cursor.get() == null) {
                            sink.success();
                        }
                    });
        });
    }

    /**
     * @see InternalCommonBatchCursorPublisher#commandOption(String, Object)
     * @see #getOverridingCommandOptions()
     */
    Publisher<T> overridingCommandOption(final String name, final Object value) {
        overridingCommandOptions.put(name, value);
        return this;
    }

    /**
     * @see #overridingCommandOption(String, Object)
     */
    Document getOverridingCommandOptions() {
        // An application may mutate `overridingCommandOptions` after subscribing to a `Publisher`.
        // Such a mutation must not conflict with `overridingCommandOptions` being read while publishing.
        // That is why we must return a shallow copy of `overridingCommandOptions`.
        return new Document(overridingCommandOptions);
    }

    @Override
    public void subscribe(final Subscriber<? super T> subscriber) {
        new BatchCursorFlux<>(this).subscribe(subscriber);
    }

    public Mono<BatchCursor<T>> batchCursor(final int initialBatchSize) {
        return batchCursor(() -> asReadOperation(initialBatchSize));
    }

    Mono<BatchCursor<T>> batchCursor(final Supplier<ReadOperation<?, AsyncBatchCursor<T>>> supplier) {
        return mongoOperationPublisher.createReadOperationMono(getTimeoutSettings(), supplier, clientSession).map(BatchCursor::new);
    }

    protected long validateMaxAwaitTime(final long maxAwaitTime, final TimeUnit timeUnit) {
        notNull("timeUnit", timeUnit);
        Long timeoutMS = mongoOperationPublisher.getTimeoutSettings().getTimeoutMS();
        long maxAwaitTimeMS = TimeUnit.MILLISECONDS.convert(maxAwaitTime, timeUnit);

        isTrueArgument("maxAwaitTimeMS must be less than timeoutMS", timeoutMS == null || timeoutMS == 0
                || timeoutMS > maxAwaitTimeMS);

        return maxAwaitTimeMS;
    }
}
