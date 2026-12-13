package io.github.mostavassoli.streamjack.consumer;

import java.util.concurrent.TimeUnit;

interface MonotonicClock {
    MonotonicClock SYSTEM = new MonotonicClock() {
        @Override
        public long now() {
            return System.nanoTime();
        }

        @Override
        public void sleep(long nanos) throws InterruptedException {
            TimeUnit.NANOSECONDS.sleep(nanos);
        }
    };

    long now();

    void sleep(long nanos) throws InterruptedException;
}
