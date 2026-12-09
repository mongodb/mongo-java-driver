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

import org.bson.UuidRepresentation;
import org.bson.codecs.Codec;
import org.bson.codecs.configuration.CodecRegistry;

import java.lang.reflect.Type;
import java.util.List;

import static org.bson.codecs.configuration.CodecRegistries.fromProviders;
import static org.bson.codecs.configuration.CodecRegistries.withUuidRepresentation;

/**
 * The client-scoped codec registry of the telemetry POC. The wrapper delegates every codec lookup to the wrapped registry. The wrapper
 * carries the {@link TelemetryStore} of one client.
 * <p>
 * The wrapper is the carrier of the client identity on the render path. A {@code Filters} node receives the registry at render time. The
 * node resolves the store with one type check, in {@link #storeOf}. A registry that is not this wrapper resolves to {@link
 * TelemetryStore#NONE}, and the node counts nothing.
 * <p>
 * The client registry has a provider layer. The provider gives the store to the codecs of {@code Bson} and MQL classes, so nested renders
 * count too.
 * <p>
 * The wrapper adds no codec cache. The delegate keeps its own cache.
 * <p>
 * This class is not part of the public API and may be removed or changed at any time.
 */
public final class TelemetryCodecRegistry implements CodecRegistry {

    private final CodecRegistry delegate;
    private final TelemetryStore store;

    TelemetryCodecRegistry(final CodecRegistry delegate, final TelemetryStore store) {
        this.delegate = delegate;
        this.store = store;
    }

    /**
     * Wraps the user registry for one client. The helper applies the uuid representation wrap and the telemetry wrap in one call. The
     * client calls this helper where it built the uuid wrap before.
     *
     * @param userRegistry the user registry
     * @param uuidRepresentation the uuid representation of the client
     * @param store the store of the client
     * @return the wrapped registry
     */
    public static CodecRegistry forClient(final CodecRegistry userRegistry, final UuidRepresentation uuidRepresentation,
            final TelemetryStore store) {
        CodecRegistry withUuid = withUuidRepresentation(userRegistry, uuidRepresentation);
        return new TelemetryCodecRegistry(fromProviders(new TelemetryCodecProvider(withUuid, store)), store);
    }

    /**
     * Resolves the store of a registry. A {@code TelemetryCodecRegistry} resolves to its own store. Every other registry resolves to
     * {@link TelemetryStore#NONE}. The method is one {@code instanceof} and one field read. It allocates nothing.
     *
     * @param registry the registry of the render call
     * @return the store that owns the render, or the disabled store
     */
    public static TelemetryStore storeOf(final CodecRegistry registry) {
        return registry instanceof TelemetryCodecRegistry ? ((TelemetryCodecRegistry) registry).store : TelemetryStore.NONE;
    }

    /**
     * Gets the store of this wrapper.
     *
     * @return the store of the client
     */
    public TelemetryStore store() {
        return store;
    }

    @Override
    public <T> Codec<T> get(final Class<T> clazz) {
        return delegate.get(clazz);
    }

    @Override
    public <T> Codec<T> get(final Class<T> clazz, final List<Type> typeArguments) {
        return delegate.get(clazz, typeArguments);
    }

    @Override
    public <T> Codec<T> get(final Class<T> clazz, final CodecRegistry registry) {
        return delegate.get(clazz, registry);
    }

    @Override
    public <T> Codec<T> get(final Class<T> clazz, final List<Type> typeArguments, final CodecRegistry registry) {
        return delegate.get(clazz, typeArguments, registry);
    }
}
