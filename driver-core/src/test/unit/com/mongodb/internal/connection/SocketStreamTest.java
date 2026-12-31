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

import com.mongodb.MongoInterruptedException;
import com.mongodb.ServerAddress;
import com.mongodb.connection.SocketSettings;
import com.mongodb.connection.SslSettings;
import com.mongodb.spi.dns.InetAddressResolver;
import org.junit.jupiter.api.Test;

import javax.net.SocketFactory;
import java.io.IOException;
import java.net.ConnectException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketException;

import static com.mongodb.ClusterFixture.createOperationContext;
import static java.util.Arrays.asList;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

final class SocketStreamTest {
    private final Socket firstSocket = mock(Socket.class);
    private final Socket secondSocket = mock(Socket.class);

    @Test
    void shouldTryTheNextAddressWhenAConnectionIsRefused() throws IOException {
        doThrow(new ConnectException("Connection refused")).when(firstSocket).connect(any(), anyInt());

        createStream().open(createOperationContext());

        verify(secondSocket).connect(eq(new InetSocketAddress(address(2), 27017)), anyInt());
    }

    @Test
    void shouldNotTryTheNextAddressWhenInterrupted() throws IOException {
        doAnswer(invocation -> {
            Thread.currentThread().interrupt();
            throw new SocketException("Closed by interrupt");
        }).when(firstSocket).connect(any(), anyInt());

        try {
            assertThrows(MongoInterruptedException.class, () -> createStream().open(createOperationContext()));
        } finally {
            assertTrue(Thread.interrupted());
        }
        verify(secondSocket, never()).connect(any(), anyInt());
    }

    private SocketStream createStream() throws IOException {
        SocketFactory socketFactory = mock(SocketFactory.class);
        when(socketFactory.createSocket()).thenReturn(firstSocket, secondSocket);
        InetAddressResolver resolver = host -> asList(address(1), address(2));
        return new SocketStream(new ServerAddress("host.example.com"), resolver, SocketSettings.builder().build(),
                SslSettings.builder().build(), socketFactory, new SimpleBufferProvider());
    }

    private static InetAddress address(final int lastByte) {
        try {
            return InetAddress.getByAddress(new byte[]{10, 0, 0, (byte) lastByte});
        } catch (IOException e) {
            throw new AssertionError(e);
        }
    }
}
