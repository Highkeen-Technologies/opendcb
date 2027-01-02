/*
 * Copyright the OpenDCB contributors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.highkeen.opendcb.eventstore.core;

import com.highkeen.opendcb.eventstore.core.StoredEvent.StoredTag;
import java.util.Set;

/**
 * Selects events by their tags: an event is selected if it has all of {@code allOf}, whatever other
 * tags it may have. Methods taking several filters select the events that at least one of them selects.
 *
 * @param allOf the tags an event must have; at least one
 */
public record TagFilter(Set<StoredTag> allOf) {

    public TagFilter {
        allOf = Set.copyOf(allOf);
        if (allOf.isEmpty()) {
            throw new IllegalArgumentException("A tag filter needs at least one tag.");
        }
    }
}
