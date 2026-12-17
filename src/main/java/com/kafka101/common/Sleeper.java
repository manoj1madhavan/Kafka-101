package com.kafka101.common;

/** Thread.sleep that keeps the interrupt flag instead of throwing a checked exception. */
public final class Sleeper {
    private Sleeper() {
    }

    public static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
