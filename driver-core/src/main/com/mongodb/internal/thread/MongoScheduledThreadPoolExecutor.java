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
package com.mongodb.internal.thread;

import com.mongodb.lang.Nullable;

import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadFactory;

import static com.mongodb.internal.thread.MongoThreadPoolExecutor.propagateTaskFailureToUncaughtExceptionHandler;

/**
 * This class is not part of the public API and may be removed or changed at any time.
 * <p>
 * See {@link MongoThreadPoolExecutor}.
 */
public final class MongoScheduledThreadPoolExecutor extends ScheduledThreadPoolExecutor {
    public MongoScheduledThreadPoolExecutor(
            final int corePoolSize,
            final ThreadFactory threadFactory) {
        super(corePoolSize, threadFactory);
        setRemoveOnCancelPolicy(true);
    }

    @Override
    protected void afterExecute(final Runnable r, @Nullable final Throwable t) {
        super.afterExecute(r, t);
        propagateTaskFailureToUncaughtExceptionHandler(r, t);
    }
}
