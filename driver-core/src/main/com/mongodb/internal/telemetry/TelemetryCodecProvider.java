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

import com.mongodb.annotations.Immutable;
import com.mongodb.client.model.mql.MqlValue;
import org.bson.codecs.Codec;
import org.bson.codecs.configuration.CodecProvider;
import org.bson.codecs.configuration.CodecRegistry;
import org.bson.conversions.Bson;

import java.lang.reflect.Type;
import java.util.Collections;
import java.util.List;

/**
 * A codec provider that gives the client store to the codecs of {@link Bson} and {@link MqlValue} classes.
 * <p>
 * A nested value renders with the registry of the codec that holds it. Without this provider, that registry does not carry the store.
 * The provider passes a {@link TelemetryCodecRegistry} to the wrapped provider before the codec is built. The wrapped provider then
 * builds the codec with the wrapper. The provider never replaces a codec.
 * <p>
 * A registry that already carries a store is passed unchanged. The outermost client therefore owns the count.
 * <p>
 * This class is not part of the public API and may be removed or changed at any time.
 */
@Immutable
final class TelemetryCodecProvider implements CodecProvider {
    private final CodecProvider wrapped;
    private final TelemetryStore store;

    TelemetryCodecProvider(final CodecProvider wrapped, final TelemetryStore store) {
        this.wrapped = wrapped;
        this.store = store;
    }

    @Override
    public <T> Codec<T> get(final Class<T> clazz, final CodecRegistry registry) {
        return get(clazz, Collections.emptyList(), registry);
    }

    @Override
    public <T> Codec<T> get(final Class<T> clazz, final List<Type> typeArguments, final CodecRegistry registry) {
        return wrapped.get(clazz, typeArguments, registryFor(clazz, registry));
    }

    // A codec of a Bson or MqlValue class renders its nested values with the registry it holds. That registry must carry the store.
    // A registry that already carries a store keeps its store, so the outer client wins.
    private CodecRegistry registryFor(final Class<?> clazz, final CodecRegistry registry) {
        if (registry instanceof TelemetryCodecRegistry
                || !(Bson.class.isAssignableFrom(clazz) || MqlValue.class.isAssignableFrom(clazz))) {
            return registry;
        }
        return new TelemetryCodecRegistry(registry, store);
    }
}
