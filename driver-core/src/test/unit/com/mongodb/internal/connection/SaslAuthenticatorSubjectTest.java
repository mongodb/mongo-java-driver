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

import com.mongodb.ClusterFixture;
import com.mongodb.MongoCredential;
import com.mongodb.MongoSecurityException;
import com.mongodb.ServerAddress;
import com.mongodb.async.FutureResultCallback;
import com.mongodb.connection.ClusterConnectionMode;
import com.mongodb.connection.ClusterId;
import com.mongodb.connection.ConnectionDescription;
import com.mongodb.connection.ServerId;
import com.mongodb.internal.async.SingleResultCallback;
import com.mongodb.lang.Nullable;
import org.bson.codecs.Decoder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import javax.security.auth.Subject;
import javax.security.sasl.SaslClient;
import javax.security.sasl.SaslException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicReference;

import static com.mongodb.MongoCredential.JAVA_SUBJECT_KEY;
import static com.mongodb.internal.connection.MessageHelper.buildSuccessfulReply;
import static java.util.Arrays.asList;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The SASL client's steps (creation, every challenge and its other calls) must run under the credential's {@link Subject}, on whatever
 * thread they run. GSSAPI (Kerberos) reads its credentials from that Subject. Calls to the server do not run under it.
 */
class SaslAuthenticatorSubjectTest {
    private static final String REPLY_THREAD_NAME = "sasl-subject-test-reply-thread";

    private final Subject javaSubject = new Subject();
    private final RecordingSaslClient saslClient = new RecordingSaslClient();
    private final AtomicReference<Subject> subjectAtCreation = new AtomicReference<>();
    private final List<Subject> subjectsAtSend = Collections.synchronizedList(new ArrayList<>());
    private ExecutorService replyExecutor;
    private TestSaslAuthenticator authenticator;
    private ConnectionDescription connectionDescription;

    @BeforeEach
    void setUp() throws Exception {
        // Start the reply thread now, outside any Subject.doAs, so that it cannot inherit the Subject.
        replyExecutor = Executors.newSingleThreadExecutor(r -> new Thread(r, REPLY_THREAD_NAME));
        replyExecutor.submit(() -> { }).get();
        MongoCredential credential = MongoCredential.createGSSAPICredential("user")
                .withMechanismProperty(JAVA_SUBJECT_KEY, javaSubject);
        authenticator = new TestSaslAuthenticator(new MongoCredentialWithCache(credential));
        connectionDescription = new ConnectionDescription(new ServerId(new ClusterId(), new ServerAddress()));
    }

    @AfterEach
    void tearDown() {
        replyExecutor.shutdownNow();
    }

    @Test
    @DisplayName("every evaluateChallenge runs under the Subject when the async replies arrive on another thread, no send does")
    void shouldEvaluateEveryChallengeUnderTheSubjectAsync() {
        TestInternalConnection connection = new ReplyOnOtherThreadConnection();
        enqueueReplies(connection);

        FutureResultCallback<Void> callback = new FutureResultCallback<>();
        authenticator.authenticateAsync(connection, connectionDescription, ClusterFixture.createOperationContext(), callback);
        callback.get();

        assertSame(javaSubject, subjectAtCreation.get());
        assertEquals(asList(javaSubject, javaSubject, javaSubject), saslClient.subjects());
        assertEveryOtherCallUnderTheSubject();
        assertTrue(saslClient.threadNames().contains(REPLY_THREAD_NAME), saslClient.threadNames().toString());
        assertEquals(Collections.nCopies(2, null), subjectsAtSend);
    }

    @Test
    @DisplayName("every evaluateChallenge runs under the Subject, no send does")
    void shouldEvaluateEveryChallengeUnderTheSubject() {
        TestInternalConnection connection = new RecordingConnection();
        enqueueReplies(connection);

        authenticator.authenticate(connection, connectionDescription, ClusterFixture.createOperationContext());

        assertSame(javaSubject, subjectAtCreation.get());
        assertEquals(asList(javaSubject, javaSubject, javaSubject), saslClient.subjects());
        assertEveryOtherCallUnderTheSubject();
        assertEquals(Collections.nCopies(2, null), subjectsAtSend);
    }

    /**
     * hasInitialResponse, isComplete and dispose each ran at least once, all under the Subject.
     */
    private void assertEveryOtherCallUnderTheSubject() {
        List<String> calls = saslClient.otherCalls();
        assertTrue(calls.contains("hasInitialResponse") && calls.contains("isComplete") && calls.contains("dispose"),
                calls.toString());
        assertEquals(Collections.nCopies(calls.size(), javaSubject), saslClient.otherCallSubjects());
    }

    @Test
    @DisplayName("a SaslException from a challenge evaluated under the Subject is the cause of the MongoSecurityException")
    void shouldWrapTheSaslExceptionOfAChallenge() {
        SaslException failure = new SaslException("challenge failed");
        saslClient.failWith(failure);
        TestInternalConnection connection = new RecordingConnection();

        MongoSecurityException e = assertThrows(MongoSecurityException.class, () ->
                authenticator.authenticate(connection, connectionDescription, ClusterFixture.createOperationContext()));

        assertSame(failure, e.getCause());
    }

    /**
     * A saslStart reply and one saslContinue reply that completes the server side: the client then evaluates the
     * initial challenge, one in the loop and one in the completion check.
     */
    private static void enqueueReplies(final TestInternalConnection connection) {
        String payload = "payload: {$binary: {base64: '', subType: '00'}}";
        connection.enqueueReply(buildSuccessfulReply("{conversationId: 1, done: false, " + payload + ", ok: 1}"));
        connection.enqueueReply(buildSuccessfulReply("{conversationId: 1, done: true, " + payload + ", ok: 1}"));
    }

    @Nullable
    @SuppressWarnings("removal")
    private static Subject currentSubject() {
        try {
            // Java 18+; the only lookup that works on Java 23+
            return (Subject) Subject.class.getMethod("current").invoke(null);
        } catch (NoSuchMethodException e) {
            return Subject.getSubject(java.security.AccessController.getContext());
        } catch (ReflectiveOperationException e) {
            throw new RuntimeException(e);
        }
    }

    private final class TestSaslAuthenticator extends SaslAuthenticator {
        TestSaslAuthenticator(final MongoCredentialWithCache credential) {
            super(credential, ClusterConnectionMode.SINGLE, ClusterFixture.getServerApi());
        }

        @Override
        public String getMechanismName() {
            return "TEST";
        }

        @Override
        protected SaslClient createSaslClient(final ServerAddress serverAddress, final OperationContext operationContext) {
            subjectAtCreation.set(currentSubject());
            return saslClient;
        }
    }

    /**
     * Records the Subject of every send.
     */
    private final class RecordingConnection extends TestInternalConnection {
        RecordingConnection() {
            super(new ServerId(new ClusterId(), new ServerAddress()));
        }

        @Override
        public <T> T sendAndReceive(final CommandMessage message, final Decoder<T> decoder, final OperationContext operationContext) {
            subjectsAtSend.add(currentSubject());
            return super.sendAndReceive(message, decoder, operationContext);
        }
    }

    /**
     * Records the Subject of every send, and delivers each reply on the reply thread, as an asynchronous stream delivers
     * it on an I/O thread.
     */
    private final class ReplyOnOtherThreadConnection extends TestInternalConnection {
        ReplyOnOtherThreadConnection() {
            super(new ServerId(new ClusterId(), new ServerAddress()));
        }

        @Override
        public <T> void sendAndReceiveAsync(final CommandMessage message, final Decoder<T> decoder,
                final OperationContext operationContext, final SingleResultCallback<T> callback) {
            subjectsAtSend.add(currentSubject());
            replyExecutor.execute(() -> super.sendAndReceiveAsync(message, decoder, operationContext, callback));
        }
    }

    /**
     * Completes after its third challenge, and records the Subject and thread of every challenge. Throws the
     * {@linkplain #failWith(SaslException) given exception} from every challenge, if any.
     */
    private static final class RecordingSaslClient implements SaslClient {
        private final List<Subject> subjects = Collections.synchronizedList(new ArrayList<>());
        private final List<String> threadNames = Collections.synchronizedList(new ArrayList<>());
        private final List<String> otherCalls = new ArrayList<>();
        private final List<Subject> otherCallSubjects = new ArrayList<>();
        @Nullable
        private volatile SaslException failure;

        void failWith(final SaslException failure) {
            this.failure = failure;
        }

        List<Subject> subjects() {
            return new ArrayList<>(subjects);
        }

        List<String> otherCalls() {
            synchronized (otherCalls) {
                return new ArrayList<>(otherCalls);
            }
        }

        List<Subject> otherCallSubjects() {
            synchronized (otherCalls) {
                return new ArrayList<>(otherCallSubjects);
            }
        }

        private void recordOtherCall(final String name) {
            synchronized (otherCalls) {
                otherCalls.add(name);
                otherCallSubjects.add(currentSubject());
            }
        }

        List<String> threadNames() {
            return new ArrayList<>(threadNames);
        }

        @Override
        public String getMechanismName() {
            return "TEST";
        }

        @Override
        public boolean hasInitialResponse() {
            recordOtherCall("hasInitialResponse");
            return true;
        }

        @Override
        public byte[] evaluateChallenge(final byte[] challenge) throws SaslException {
            subjects.add(currentSubject());
            threadNames.add(Thread.currentThread().getName());
            SaslException failure = this.failure;
            if (failure != null) {
                throw failure;
            }
            return new byte[0];
        }

        @Override
        public boolean isComplete() {
            recordOtherCall("isComplete");
            return subjects.size() >= 3;
        }

        @Override
        public byte[] unwrap(final byte[] incoming, final int offset, final int len) {
            throw new UnsupportedOperationException();
        }

        @Override
        public byte[] wrap(final byte[] outgoing, final int offset, final int len) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Object getNegotiatedProperty(final String propName) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void dispose() {
            recordOtherCall("dispose");
        }
    }
}
