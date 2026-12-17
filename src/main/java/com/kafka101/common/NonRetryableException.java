package com.kafka101.common;

/** A permanent problem, such as a bad payload or failed validation. Retrying won't help, so it goes straight to the DLQ. */
public class NonRetryableException extends RuntimeException {
    public NonRetryableException(String message) {
        super(message);
    }
}
