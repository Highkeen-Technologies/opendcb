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

import com.highkeen.opendcb.integrations.axon.JdbcTransactionManager;
import org.axonframework.messaging.core.unitofwork.transaction.TransactionManager;
import org.springframework.beans.factory.BeanFactory;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.jdbc.autoconfigure.DataSourceAutoConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Conditional;

import javax.sql.DataSource;

/**
 * Provides the {@link TransactionManager} the token store of {@link OpenDcbTokenStoreAutoConfiguration} cannot work
 * without, for the same {@link DataSource}.
 *
 * <p>Backs off when Axon's own Spring Boot extension is present and found a Spring transaction manager to wrap: that
 * one also covers {@code @Transactional} and JPA. It is ordered after that auto-configuration, and before the one that
 * would otherwise fall back to no transactions at all. Both are referred to by name, as this module does not depend on
 * Axon's Spring extension.
 */
@AutoConfiguration(
        after = DataSourceAutoConfiguration.class,
        afterName = {
                "com.highkeen.opendcb.springboot.axon.OpenDcbPostgresAutoConfiguration",
                "org.axonframework.extension.springboot.autoconfig.JdbcTransactionAutoConfiguration"
        },
        beforeName = "org.axonframework.extension.springboot.autoconfig.NoOpTransactionAutoConfiguration"
)
public class OpenDcbTransactionManagerAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean(TransactionManager.class)
    @Conditional(OnAnyDataSourceCondition.class)
    public TransactionManager openDcbTransactionManager(BeanFactory beanFactory) {
        return new JdbcTransactionManager(OpenDcbTokenStoreAutoConfiguration.resolveEventStoreDataSource(beanFactory));
    }
}
