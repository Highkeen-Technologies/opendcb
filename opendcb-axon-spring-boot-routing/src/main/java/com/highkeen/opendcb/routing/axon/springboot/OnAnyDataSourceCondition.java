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
package com.highkeen.opendcb.routing.axon.springboot;

import org.springframework.boot.autoconfigure.condition.AnyNestedCondition;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;

import javax.sql.DataSource;

/**
 * Matches when there is a database to keep tokens in. The event store's {@link DataSource} is looked for by name, as
 * it is not a default candidate and therefore invisible to a condition on its type.
 */
class OnAnyDataSourceCondition extends AnyNestedCondition {

    OnAnyDataSourceCondition() {
        super(ConfigurationPhase.REGISTER_BEAN);
    }

    @ConditionalOnBean(DataSource.class)
    static class ApplicationDataSource {
    }

    @ConditionalOnBean(name = OpenDcbTokenStoreAutoConfiguration.EVENT_STORE_DATASOURCE_BEAN_NAME)
    static class EventStoreDataSource {
    }
}
