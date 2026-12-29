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

package com.mongodb.internal.connection.netty;

import com.mongodb.MongoOperationTimeoutException;
import com.mongodb.ServerAddress;
import com.mongodb.connection.AsyncCompletionHandler;
import com.mongodb.connection.SocketSettings;
import com.mongodb.connection.SslSettings;
import com.mongodb.internal.TimeoutContext;
import com.mongodb.internal.connection.OperationContext;
import com.mongodb.internal.connection.Stream;
import io.netty.buffer.PooledByteBufAllocator;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.nio.NioSocketChannel;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.net.InetAddress;
import java.net.ServerSocket;
import java.util.Arrays;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertSame;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class NettyStreamOpenTimeoutTest {

    @Test
    @DisplayName("open should fail when the operation timeout expires before the next address is tried")
    void shouldFailOpenWhenTimeoutExpiresBeforeNextAddress() throws Exception {
        MongoOperationTimeoutException timeoutException = new MongoOperationTimeoutException("expired");
        TimeoutContext timeoutContext = mock(TimeoutContext.class);
        when(timeoutContext.getConnectTimeoutMs()).thenReturn(10_000).thenThrow(timeoutException);
        OperationContext operationContext = mock(OperationContext.class);
        when(operationContext.getTimeoutContext()).thenReturn(timeoutContext);

        InetAddress loopback = InetAddress.getLoopbackAddress();
        NioEventLoopGroup eventLoopGroup = new NioEventLoopGroup();
        try {
            Stream stream = new NettyStreamFactory(host -> Arrays.asList(loopback, loopback),
                    SocketSettings.builder().build(), SslSettings.builder().build(),
                    eventLoopGroup, NioSocketChannel.class, PooledByteBufAllocator.DEFAULT, null)
                    .create(new ServerAddress("127.0.0.1", closedPort()));
            CompletableFuture<Throwable> failure = new CompletableFuture<>();

            stream.openAsync(operationContext, new AsyncCompletionHandler<Void>() {
                @Override
                public void completed(final Void result) {
                    failure.complete(null);
                }

                @Override
                public void failed(final Throwable t) {
                    failure.complete(t);
                }
            });

            assertSame(timeoutException, failure.get(10, TimeUnit.SECONDS));
        } finally {
            eventLoopGroup.shutdownGracefully(0, 1, TimeUnit.SECONDS).syncUninterruptibly();
        }
    }

    private static int closedPort() throws Exception {
        try (ServerSocket serverSocket = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            return serverSocket.getLocalPort();
        }
    }
}
