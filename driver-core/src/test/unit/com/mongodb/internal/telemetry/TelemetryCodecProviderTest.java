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

package com.mongodb.internal.telemetry;

import com.mongodb.MongoClientSettings;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.mql.MqlBoolean;
import com.mongodb.client.model.mql.MqlValues;
import org.bson.BsonDocument;
import org.bson.BsonDocumentWriter;
import org.bson.BsonReader;
import org.bson.BsonWriter;
import org.bson.Document;
import org.bson.UuidRepresentation;
import org.bson.codecs.BsonCodec;
import org.bson.codecs.BsonValueCodecProvider;
import org.bson.codecs.Codec;
import org.bson.codecs.DecoderContext;
import org.bson.codecs.DocumentCodec;
import org.bson.codecs.EncoderContext;
import org.bson.codecs.ValueCodecProvider;
import org.bson.codecs.configuration.CodecConfigurationException;
import org.bson.codecs.configuration.CodecProvider;
import org.bson.codecs.configuration.CodecRegistry;
import org.bson.codecs.pojo.PojoCodecProvider;
import org.bson.conversions.Bson;
import org.bson.types.CodeWithScope;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static com.mongodb.client.model.Filters.eq;
import static com.mongodb.client.model.Filters.lt;
import static com.mongodb.internal.telemetry.TelemetryCodecRegistry.forClient;
import static com.mongodb.internal.telemetry.TelemetryCodecRegistry.storeOf;
import static java.util.Arrays.asList;
import static org.bson.codecs.configuration.CodecRegistries.fromCodecs;
import static org.bson.codecs.configuration.CodecRegistries.fromProviders;
import static org.bson.codecs.configuration.CodecRegistries.fromRegistries;
import static org.bson.codecs.configuration.CodecRegistries.withUuidRepresentation;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class TelemetryCodecProviderTest {

    private TelemetryStore store;
    private CodecRegistry registry;

    @BeforeEach
    public void setUp() {
        store = TelemetryStore.create();
        registry = forClient(MongoClientSettings.getDefaultCodecRegistry(), UuidRepresentation.JAVA_LEGACY, store);
    }

    @Test
    public void aCacheHitReturnsTheSameCodecInstance() {
        Bson filter = eq("a", 1);
        assertSame(registry.get(filter.getClass()), registry.get(filter.getClass()));
        assertSame(registry.get(Document.class), registry.get(Document.class));
    }

    @Test
    public void theBsonCodecOfTheClientCountsOnTheStore() {
        encode(registry, eq("a", 1));
        assertEquals(Map.of("queryBuilders", 1L), store.drain());
    }

    @Test
    public void nonBsonClassesKeepTheChildRegistry() {
        CapturingProvider capturing = new CapturingProvider();
        CodecRegistry capturingRegistry = forClient(fromRegistries(fromProviders(capturing),
                MongoClientSettings.getDefaultCodecRegistry()), UuidRepresentation.JAVA_LEGACY, store);
        capturingRegistry.get(Integer.class);
        capturingRegistry.get(Document.class);
        capturingRegistry.get(eq("a", 1).getClass());

        assertFalse(capturing.registries.get(Integer.class) instanceof TelemetryCodecRegistry);
        assertSame(store, storeOf(capturing.registries.get(Document.class)));
        assertSame(store, storeOf(capturing.registries.get(eq("a", 1).getClass())));
    }

    @Test
    public void aPrebuiltUserCodecIsReturnedUnchanged() {
        BsonCodec userCodec = new BsonCodec(MongoClientSettings.getDefaultCodecRegistry()) {
        };
        CodecRegistry userRegistry = forClient(fromRegistries(fromCodecs(userCodec),
                MongoClientSettings.getDefaultCodecRegistry()), UuidRepresentation.JAVA_LEGACY, store);

        assertSame(userCodec, userRegistry.get(Bson.class));
        // The prebuilt codec keeps its own registry, so its nested render counts nothing.
        userCodec.encode(new BsonDocumentWriter(new BsonDocument()), eq("a", 1), EncoderContext.builder().build());
        assertTrue(store.drain().isEmpty());
    }

    @Test
    public void aUserProviderForABsonClassReceivesTheWrapper() {
        CodecRegistry userRegistry = forClient(fromRegistries(fromProviders(new DocumentOnlyProvider()),
                MongoClientSettings.getDefaultCodecRegistry()), UuidRepresentation.JAVA_LEGACY, store);

        encode(userRegistry, new Document("$and", asList(eq("a", 1))));
        assertEquals(Map.of("queryBuilders", 1L), store.drain());
    }

    @Test
    public void theProviderNeverSubstitutesACodec() {
        Set<Class<?>> classes = Set.of(Document.class, Integer.class, eq("a", 1).getClass());
        RecordingCodecProvider recording = new RecordingCodecProvider(classes);
        CodecRegistry substitutingRegistry = forClient(fromRegistries(fromProviders(recording),
                MongoClientSettings.getDefaultCodecRegistry()), UuidRepresentation.JAVA_LEGACY, store);

        for (Class<?> clazz : classes) {
            Codec<?> codec = substitutingRegistry.get(clazz);
            assertSame(recording.built.get(clazz), codec);
        }
    }

    @Test
    public void theOuterClientWinsOnTheNestedPath() {
        TelemetryStore storeA = TelemetryStore.create();
        TelemetryStore storeB = TelemetryStore.create();
        CodecRegistry clientA = forClient(MongoClientSettings.getDefaultCodecRegistry(), UuidRepresentation.JAVA_LEGACY, storeA);
        CodecRegistry clientB = forClient(clientA, UuidRepresentation.JAVA_LEGACY, storeB);

        new Document("$and", asList(eq("a", 1))).toBsonDocument(Document.class, clientB).size();

        assertEquals(Map.of("queryBuilders", 1L), storeB.drain());
        assertTrue(storeA.drain().isEmpty());
    }

    @Test
    public void theDocumentCodeWithScopeCycleIsSafe() {
        assertNotNull(registry.get(Document.class));
        assertNotNull(registry.get(CodeWithScope.class));

        Document document = new Document("c", new CodeWithScope("x", new Document("y", 1)));
        assertEquals(encode(MongoClientSettings.getDefaultCodecRegistry(), document), encode(registry, document));
    }

    @Test
    public void theRenderIsByteIdentical() {
        CodecRegistry plain = withUuidRepresentation(MongoClientSettings.getDefaultCodecRegistry(), UuidRepresentation.JAVA_LEGACY);
        List<Document> documents = new ArrayList<>();
        documents.add(new Document("$and", asList(eq("a", 1), lt("b", 2))));
        documents.add(new Document("list", asList(eq("a", 1))));
        documents.add(new Document("map", Collections.singletonMap("k", eq("a", 1))));
        documents.add(new Document("outer", new Document("inner", eq("a", 1))));

        for (Document document : documents) {
            assertEquals(encode(plain, document), encode(registry, document));
        }
    }

    @Test
    public void aMissThrowsTheSameMessage() {
        CodecConfigurationException expected = assertThrows(CodecConfigurationException.class,
                () -> MongoClientSettings.getDefaultCodecRegistry().get(Thread.class));
        CodecConfigurationException actual = assertThrows(CodecConfigurationException.class, () -> registry.get(Thread.class));

        assertEquals(expected.getMessage(), actual.getMessage());
    }

    @Test
    public void aPojoFieldWithABuilderCounts() {
        CodecRegistry pojoRegistry = forClient(fromRegistries(MongoClientSettings.getDefaultCodecRegistry(),
                fromProviders(PojoCodecProvider.builder().automatic(true).build())), UuidRepresentation.JAVA_LEGACY, store);
        Holder holder = new Holder();
        holder.setFilter(eq("a", 1));

        encode(pojoRegistry, holder);
        assertEquals(Map.of("queryBuilders", 1L), store.drain());
    }

    @Test
    public void aRawRootWithANestedBuilderCountsAfterTheUnwrap() {
        // The raw root renders lazily. The nested count happens when the wrapper unwraps.
        BsonDocument root = new Document("$and", asList(eq("a", 1))).toBsonDocument(Document.class, registry);
        assertTrue(store.drain().isEmpty());

        assertEquals(1, root.size());
        assertEquals(Map.of("queryBuilders", 1L), store.drain());
    }

    @Test
    public void theMqlCodecCountsOnTheStore() {
        MqlBoolean expression = e2();
        encodeField(registry, expression);
        // Each user call counts in queryBuilders and in mqlBuilders. E2 has three calls: current, getInteger and gte.
        assertEquals(Map.of("queryBuilders", 3L, "mqlBuilders", 3L), store.drain());
    }

    @Test
    public void theMqlCodecIsCached() {
        Class<?> mqlClass = e2().getClass();
        assertSame(registry.get(mqlClass), registry.get(mqlClass));
    }

    @Test
    public void aRegistryWithoutTheMqlProviderStillMisses() {
        CodecRegistry plain = fromProviders(new BsonValueCodecProvider(), new ValueCodecProvider());
        Class<?> mqlClass = e2().getClass();
        CodecConfigurationException expected = assertThrows(CodecConfigurationException.class, () -> plain.get(mqlClass));
        CodecConfigurationException actual = assertThrows(CodecConfigurationException.class,
                () -> forClient(plain, UuidRepresentation.JAVA_LEGACY, store).get(mqlClass));

        assertEquals(expected.getMessage(), actual.getMessage());
    }

    @Test
    public void theMqlRenderIsByteIdentical() {
        MqlBoolean expression = e3();
        BsonDocument expected = Filters.expr(expression).toBsonDocument(BsonDocument.class, MongoClientSettings.getDefaultCodecRegistry());
        BsonDocument actual = Filters.expr(expression).toBsonDocument(BsonDocument.class, registry);

        assertEquals(expected, actual);
    }

    // The expression of two MQL operators: $getField and $gte.
    private static MqlBoolean e2() {
        return MqlValues.current().getInteger("a").gte(MqlValues.of(5));
    }

    // The expression of three MQL operators: $getField, $add and $gte.
    private static MqlBoolean e3() {
        return MqlValues.current().getInteger("a").add(MqlValues.of(1)).gte(MqlValues.of(5));
    }

    @SuppressWarnings("unchecked")
    private static BsonDocument encodeField(final CodecRegistry codecRegistry, final Object value) {
        Codec<Object> codec = (Codec<Object>) codecRegistry.get(value.getClass());
        BsonDocument document = new BsonDocument();
        BsonDocumentWriter writer = new BsonDocumentWriter(document);
        writer.writeStartDocument();
        writer.writeName("v");
        codec.encode(writer, value, EncoderContext.builder().build());
        writer.writeEndDocument();
        return document;
    }

    @SuppressWarnings("unchecked")
    private static BsonDocument encode(final CodecRegistry codecRegistry, final Object value) {
        Codec<Object> codec = (Codec<Object>) codecRegistry.get(value.getClass());
        BsonDocument document = new BsonDocument();
        codec.encode(new BsonDocumentWriter(document), value, EncoderContext.builder().build());
        return document;
    }

    public static final class Holder {
        private Bson filter;

        public Bson getFilter() {
            return filter;
        }

        public void setFilter(final Bson filter) {
            this.filter = filter;
        }
    }

    /**
     * Records the registry argument of each lookup. It builds no codec.
     */
    private static final class CapturingProvider implements CodecProvider {
        private final Map<Class<?>, CodecRegistry> registries = new HashMap<>();

        @Override
        public <T> Codec<T> get(final Class<T> clazz, final CodecRegistry registry) {
            registries.put(clazz, registry);
            return null;
        }
    }

    /**
     * Builds a codec for {@code Document} only. The codec uses the registry argument.
     */
    private static final class DocumentOnlyProvider implements CodecProvider {
        @Override
        @SuppressWarnings("unchecked")
        public <T> Codec<T> get(final Class<T> clazz, final CodecRegistry registry) {
            return clazz == Document.class ? (Codec<T>) new DocumentCodec(registry) : null;
        }
    }

    /**
     * Builds one stub codec for each listed class, and keeps the instance for the assertion.
     */
    private static final class RecordingCodecProvider implements CodecProvider {
        private final Set<Class<?>> classes;
        private final Map<Class<?>, Codec<?>> built = new HashMap<>();

        RecordingCodecProvider(final Set<Class<?>> classes) {
            this.classes = classes;
        }

        @Override
        @SuppressWarnings("unchecked")
        public <T> Codec<T> get(final Class<T> clazz, final CodecRegistry registry) {
            if (!classes.contains(clazz)) {
                return null;
            }
            Codec<T> codec = (Codec<T>) new StubCodec();
            built.put(clazz, codec);
            return codec;
        }
    }

    private static final class StubCodec implements Codec<Object> {
        @Override
        public void encode(final BsonWriter writer, final Object value, final EncoderContext encoderContext) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Object decode(final BsonReader reader, final DecoderContext decoderContext) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Class<Object> getEncoderClass() {
            return Object.class;
        }
    }
}
