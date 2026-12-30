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
package com.highkeen.opendcb.integrations.axon;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AppendNotifierTest {

    @Test
    void onlyRunsWhileSomethingListens() {
        AppendNotifier notifier = new AppendNotifier(() -> 0, Duration.ofMillis(10));
        AppendNotifier.Listener listener = position -> { };
        assertFalse(notifier.isRunning());

        notifier.register(listener);
        assertTrue(notifier.isRunning());

        notifier.deregister(listener);
        assertFalse(notifier.isRunning());
    }

    @Test
    void keepsPollingAfterTheStoreWasUnavailable() throws Exception {
        AtomicInteger polls = new AtomicInteger();
        AppendNotifier notifier = new AppendNotifier(() -> {
            if (polls.incrementAndGet() <= 2) {
                throw new IllegalStateException("database unavailable");
            }
            return 1;
        }, Duration.ofMillis(10));
        Semaphore signals = new Semaphore(0);
        AppendNotifier.Listener listener = position -> signals.release();

        notifier.register(listener);

        assertTrue(signals.tryAcquire(10, TimeUnit.SECONDS));
        notifier.deregister(listener);
    }

    @Test
    void oneFailingListenerDoesNotAffectOthers() throws Exception {
        AppendNotifier notifier = new AppendNotifier(() -> 1, Duration.ofMillis(10));
        Semaphore signals = new Semaphore(0);
        AppendNotifier.Listener failing = position -> {
            throw new IllegalStateException("broken consumer");
        };
        AppendNotifier.Listener healthy = position -> signals.release();
        notifier.register(failing);
        notifier.register(healthy);

        assertTrue(signals.tryAcquire(3, 10, TimeUnit.SECONDS));
        notifier.deregister(failing);
        notifier.deregister(healthy);
    }

    @Test
    void rejectsAnIntervalThatWouldPollNonStop() {
        assertThrows(IllegalArgumentException.class, () -> new AppendNotifier(() -> 0, Duration.ZERO));
    }
}
