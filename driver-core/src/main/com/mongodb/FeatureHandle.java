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

package com.mongodb;

import com.mongodb.annotations.Sealed;

/**
 * The handle of one feature label of the telemetry POC. A framework registers the handle once with
 * {@link MongoDriverInformation#register} and keeps it. The framework calls {@link #used()} at the execution site of the feature, on
 * first use.
 * <p>
 * The handle is a latch: it flips once, then stays flipped. After the first call, every later call is one cheap read. The handle never
 * touches any set or map on any use path.
 * <p>
 * POC scope: this interface is the entire public label surface of the telemetry POC.
 */
@Sealed
public interface FeatureHandle {

    /**
     * Flips the latch on first use of the feature.
     */
    void used();
}
