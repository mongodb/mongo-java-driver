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

/**
 * One counter key of the telemetry POC registry. The registry covers the two Product P0 questions: query construction and bulk writes.
 * <p>
 * Append new values at the end only. Never reuse an ordinal. The ordinal is the array index of the counter store. A changed ordinal
 * breaks the index.
 * <p>
 * This class is not part of the public API and may be removed or changed at any time.
 */
public enum ApiCounter {
    /**
     * The user built a query with a typed builder helper, for example {@code Filters.eq}.
     */
    QUERY_BUILDERS("queryBuilders"),
    /**
     * The user passed a raw filter, as a {@code Document} or a {@code BsonDocument}, to a query method.
     */
    QUERY_RAW("queryRaw"),
    /**
     * The user called the client-level bulk write API.
     */
    BULK_WRITE_CLIENT("bulkWriteClient"),
    /**
     * The user called the collection-level bulk write API.
     */
    BULK_WRITE_COLLECTION("bulkWriteCollection"),
    /**
     * The user built an expression with the typed MQL API. Each rendered MQL operator counts once. The same render also counts in
     * {@code queryBuilders}.
     */
    MQL_BUILDERS("mqlBuilders");
    private final String key;

    ApiCounter(final String key) {
        this.key = key;
    }

    /**
     * Gets the key name of the counter. The sampler writes this name into the log line.
     *
     * @return the key name
     */
    public String key() {
        return key;
    }
}
