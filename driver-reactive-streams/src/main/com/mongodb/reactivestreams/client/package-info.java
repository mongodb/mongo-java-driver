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

/**
 * This package contains classes for the reactive stream client implementation.
 * <p>
 * All API {@link Publisher}s are
 * <a href="https://projectreactor.io/docs/core/release/reference/reactiveProgramming.html#reactive.hotCold">cold</a>,
 * meaning that nothing happens until they are subscribed to.
 * So just creating a {@link Publisher} won’t cause any network IO.
 * It’s not until {@link Publisher#subscribe(Subscriber)} is called that the driver executes
 * operations.
 * <p>
 * All API {@link Publisher}s are
 * <a href="https://github.com/reactive-streams/reactive-streams-jvm/tree/v1.0.4#1.11">unicast</a>:
 * each {@link Subscription} to a {@link Publisher} relates to a separate set of
 * operations, as identified by {@link CommandEvent#getOperationId()}
 * (not to be confused with commands, as identified by {@link CommandEvent#getRequestId()}),
 * and its {@link Subscriber} receives its own specific set of results.
 * Usually, a single {@link Subscription} causes execution of a single operation, but in some cases, like
 * {@link GridFSBucket#uploadFromPublisher(ClientSession, BsonValue, String, Publisher, GridFSUploadOptions)},
 * it causes execution of multiple operations.
 */

@NonNullApi
package com.mongodb.reactivestreams.client;

import com.mongodb.lang.NonNullApi;
// the following imports are used only in the API documentation comment, which `UnusedImports` does not take into account
// CHECKSTYLE.OFF: UnusedImports
import com.mongodb.client.gridfs.model.GridFSUploadOptions;
import com.mongodb.event.CommandEvent;
import com.mongodb.reactivestreams.client.gridfs.GridFSBucket;
import org.bson.BsonValue;
import org.reactivestreams.Publisher;
import org.reactivestreams.Subscriber;
import org.reactivestreams.Subscription;
// CHECKSTYLE.ON: UnusedImports
