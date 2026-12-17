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

package com.mongodb.client;

import com.mongodb.MongoClientSettings;
import com.mongodb.MongoNamespace;
import com.mongodb.client.model.Collation;
import com.mongodb.client.model.changestream.ChangeStreamDocument;
import com.mongodb.client.model.changestream.OperationType;
import com.mongodb.event.CommandStartedEvent;
import com.mongodb.internal.connection.TestCommandListener;
import org.bson.BsonDocument;
import org.bson.BsonString;
import org.bson.BsonValue;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Stream;

import static com.mongodb.ClusterFixture.isDiscoverableReplicaSet;
import static com.mongodb.client.Fixture.getMongoClientSettingsBuilder;
import static com.mongodb.client.Fixture.getPrimary;
import static java.util.stream.Collectors.toList;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

public class ChangeStreamIterableIntegrationTest {
    protected static final MongoNamespace NAMESPACE = new MongoNamespace(ChangeStreamIterableIntegrationTest.class.getSimpleName(), "test");

    private MongoClient client;
    private MongoCollection<Document> collection;
    private TestCommandListener commandListener;

    @BeforeEach
    void beforeEach() {
        assumeTrue(isDiscoverableReplicaSet());
        commandListener = new TestCommandListener();
        client = createClient(getMongoClientSettingsBuilder()
                .addCommandListener(commandListener)
                .build());
        MongoDatabase database = client.getDatabase(NAMESPACE.getDatabaseName());
        database.drop();
        collection = database.getCollection(NAMESPACE.getCollectionName());
    }

    @AfterEach
    void afterEach() {
        if (client != null) {
            client.close();
        }
    }

    protected MongoClient createClient(final MongoClientSettings settings) {
        return MongoClients.create(settings);
    }

    /**
     * {@link ChangeStreamIterable#withDocumentClass(Class)} returns a new {@link MongoIterable},
     * which must handle batch size correctly.
     */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    protected void batchSizeWorksForWithDocumentClass(final boolean batchSizeBeforeWithDocumentClass) {
        int batchSize = 3;
        int batchCount = 2;
        int ignoredBatchSize = batchSize * 2;
        ChangeStreamIterable<Document> iterable = collection.watch();
        iterable.batchSize(ignoredBatchSize);
        MongoIterable<Document> configuredIterable = batchSizeBeforeWithDocumentClass
                ? iterable.batchSize(batchSize).withDocumentClass(Document.class)
                : iterable.withDocumentClass(Document.class).batchSize(batchSize);
        iterable.batchSize(ignoredBatchSize);
        try (MongoCursor<Document> cursor = configuredIterable.cursor()) {
            List<Document> insertedDocuments = Stream.generate(Document::new).limit(batchSize * batchCount).collect(toList());
            collection.insertMany(insertedDocuments);
            for (int i = 0; i < insertedDocuments.size(); i++) {
                assertEquals(OperationType.INSERT.getValue(), cursor.next().get("operationType"));
            }
            commandListener.getCommandStartedEvents("getMore").stream()
                    .map(CommandStartedEvent::getCommand)
                    .forEach(command -> assertEquals(batchSize, command.getInt32("batchSize").intValue()));
        }
    }

    /**
     * @see #batchSizeWorksForWithDocumentClass(boolean)
     */
    @Test
    protected void commandOptionWorksForWithDocumentClass() {
        assertCommand(
                iterable -> {
                    Document collation = new Document("locale", "en");
                    Document ignoredCollation = new Document("locale", "ignored");
                    iterable.commandOption("collation", ignoredCollation);
                    MongoIterable<Document> configuredIterable = iterable.commandOption("collation", collation).withDocumentClass(Document.class);
                    iterable.commandOption("collation", ignoredCollation);
                    return configuredIterable;
                },
                command -> {
                    BsonValue actualCollation = command.get("collation");
                    assertEquals(new BsonDocument("locale", new BsonString("en")), actualCollation);
                });
    }

    @Test
    void commandOption() {
        assertCommand(
                iterable -> iterable
                        .commandOption("collation", new BsonDocument("locale", new BsonString("en")))
                        .collation(Collation.builder().locale("overridden").build()),
                command -> {
                    assertEquals(new BsonDocument("locale", new BsonString("en")), command.getDocument("collation"));
                });
    }

    @Test
    void commandOptionsReusedWithoutModificationsWhenResuming() throws Exception {
        BsonDocument causeChangeStreamResumeFailPoint = BsonDocument.parse("{"
                + "    configureFailPoint: 'failCommand',"
                + "    mode: { times: 1 },"
                + "    data: {"
                + "        failCommands: ['getMore'],"
                + "        errorCode: 10107,"
                + "        errorLabels: ['ResumableChangeStreamError']"
                + "    }"
                + "}");
        ChangeStreamIterable<Document> iterable = collection.watch().commandOption("allowDiskUse", true);
        try (FailPoint ignored = FailPoint.enable(causeChangeStreamResumeFailPoint, getPrimary());
             MongoChangeStreamCursor<ChangeStreamDocument<Document>> cursor = iterable.cursor()) {
            iterable.commandOption("allowDiskUse", false);
            collection.insertOne(new Document());
            // change stream resumes here, another `aggregate` is executed
            assertNotNull(cursor.next());
        }
        List<BsonDocument> commands = commandListener.getCommandStartedEvents("aggregate").stream()
                .map(CommandStartedEvent::getCommand).collect(toList());
        assertEquals(2, commands.size());
        commands.forEach(command -> assertTrue(command.getBoolean("allowDiskUse").getValue()));
    }

    private void assertCommand(
            final Function<ChangeStreamIterable<?>, MongoIterable<?>> iterableTuner,
            final Consumer<BsonDocument> asserter) {
        MongoIterable<?> iterable = iterableTuner.apply(collection.watch());
        iterable.cursor().close();
        asserter.accept(commandListener.getCommandStartedEvent("aggregate").getCommand());
    }
}
