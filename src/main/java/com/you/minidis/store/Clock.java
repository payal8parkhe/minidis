package com.you.minidis.store;

/**
 * Time abstraction allowing deterministic, zero-sleep testing of time-based features.
 */
@FunctionalInterface
public interface Clock {

    long nowMillis();

    Clock SYSTEM = System::currentTimeMillis;

    final class FakeClock implements Clock {
        private volatile long currentMillis;

        public FakeClock(long startMillis) {
            this.currentMillis = startMillis;
        }

        public FakeClock() {
            this(System.currentTimeMillis());
        }

        @Override
        public long nowMillis() {
            return currentMillis;
        }

        public void advanceMillis(long delta) {
            if (delta < 0) {
                throw new IllegalArgumentException("Time cannot move backward");
            }
            this.currentMillis += delta;
        }

        public void advanceSeconds(long seconds) {
            advanceMillis(seconds * 1000L);
        }

        public void setTime(long epochMillis) {
            this.currentMillis = epochMillis;
        }
    }
}
