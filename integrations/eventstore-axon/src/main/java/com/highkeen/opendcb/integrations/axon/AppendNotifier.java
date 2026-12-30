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

import java.time.Duration;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/**
 * Tells open event streams that new events were appended, so that consumers do not have to fall back on their own
 * (seconds long) timers.
 *
 * <p>Appends made through this engine are signalled right away. Appends made by other JVMs are found by polling the
 * highest position in the store: one query per interval for the whole engine, however many streams are open. The
 * polling thread is a daemon and only exists while at least one stream has a callback registered.
 *
 * <p>Listeners always run on the notifier's own thread, never on the thread that appended.
 */
final class AppendNotifier {

    private static final System.Logger LOGGER = System.getLogger(AppendNotifier.class.getName());

    /** Receives the highest known position in the store. Must be quick and must not block. */
    @FunctionalInterface
    interface Listener {

        void onPosition(long maxPosition);
    }

    private final LongSupplier maxPosition;
    private final long pollIntervalMillis;
    private final Set<Listener> listeners = ConcurrentHashMap.newKeySet();
    private ScheduledExecutorService executor;

    AppendNotifier(LongSupplier maxPosition, Duration pollInterval) {
        this.maxPosition = Objects.requireNonNull(maxPosition, "maxPosition must not be null");
        this.pollIntervalMillis = Objects.requireNonNull(pollInterval, "pollInterval must not be null").toMillis();
        if (pollIntervalMillis < 1) {
            throw new IllegalArgumentException("pollInterval must be at least 1 millisecond, got " + pollInterval);
        }
    }

    synchronized void register(Listener listener) {
        listeners.add(listener);
        if (executor == null) {
            executor = Executors.newSingleThreadScheduledExecutor(runnable -> {
                Thread thread = new Thread(runnable, "opendcb-append-notifier");
                thread.setDaemon(true);
                return thread;
            });
            executor.scheduleWithFixedDelay(
                    this::poll, pollIntervalMillis, pollIntervalMillis, TimeUnit.MILLISECONDS);
        }
    }

    synchronized void deregister(Listener listener) {
        listeners.remove(listener);
        if (listeners.isEmpty() && executor != null) {
            executor.shutdown();
            executor = null;
        }
    }

    /** Signals an append made by this JVM without waiting for the next poll. */
    synchronized void appended(long position) {
        if (executor != null) {
            try {
                executor.execute(() -> signal(position));
            } catch (RejectedExecutionException e) {
                LOGGER.log(System.Logger.Level.DEBUG, "Could not signal an append; the next poll will find it", e);
            }
        }
    }

    synchronized boolean isRunning() {
        return executor != null;
    }

    private void poll() {
        try {
            signal(maxPosition.getAsLong());
        } catch (RuntimeException e) {
            // An exception escaping a scheduled task cancels it for good, so a brief database outage would
            // silently end all notifications.
            LOGGER.log(System.Logger.Level.WARNING, "Could not poll the event store for new events; will retry", e);
        }
    }

    private void signal(long position) {
        for (Listener listener : listeners) {
            try {
                listener.onPosition(position);
            } catch (RuntimeException e) {
                LOGGER.log(System.Logger.Level.WARNING, "An event stream callback failed", e);
            }
        }
    }
}
