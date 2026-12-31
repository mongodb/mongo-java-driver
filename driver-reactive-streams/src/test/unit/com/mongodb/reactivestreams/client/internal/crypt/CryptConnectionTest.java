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

package com.mongodb.reactivestreams.client.internal.crypt;

import com.mongodb.ServerAddress;
import com.mongodb.connection.ClusterId;
import com.mongodb.connection.ConnectionDescription;
import com.mongodb.connection.ServerId;
import com.mongodb.internal.async.SingleResultCallback;
import com.mongodb.internal.connection.AsyncConnection;
import com.mongodb.internal.connection.MessageSequences.EmptyMessageSequences;
import com.mongodb.internal.crypt.capi.MongoCrypt;
import com.mongodb.internal.validator.NoOpFieldNameValidator;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.codecs.BsonDocumentCodec;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static com.mongodb.ClusterFixture.createOperationContext;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

final class CryptConnectionTest {

    @Test
    void shouldCompleteCallbackWhenNoResponseIsExpected() throws Exception {
        AsyncConnection wrapped = mock(AsyncConnection.class);
        when(wrapped.getDescription()).thenReturn(new ConnectionDescription(new ServerId(new ClusterId(), new ServerAddress())));
        doAnswer(invocation -> {
            SingleResultCallback<?> callback = invocation.getArgument(8);
            callback.onResult(null, null);
            return null;
        }).when(wrapped).commandAsync(anyString(), any(), any(), any(), any(), any(), anyBoolean(), any(), any());
        Crypt crypt = new Crypt(mock(MongoCrypt.class), null, null, new HashMap<>(), new HashMap<>(),
                true, null, null, null, null);

        CompletableFuture<BsonDocument> result = new CompletableFuture<>();
        new CryptConnection(wrapped, crypt).commandAsync("db", new BsonDocument("insert", new BsonInt32(1)),
                NoOpFieldNameValidator.INSTANCE, null, new BsonDocumentCodec(), createOperationContext(), false,
                EmptyMessageSequences.INSTANCE, (r, t) -> {
                    if (t != null) {
                        result.completeExceptionally(t);
                    } else {
                        result.complete(r);
                    }
                });

        assertNull(result.get(5, TimeUnit.SECONDS));
    }
}
