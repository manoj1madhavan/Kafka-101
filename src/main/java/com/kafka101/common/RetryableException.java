package com.kafka101.common;

/** A temporary problem, such as a timeout or a downstream service being unavailable. Worth retrying. */
public class RetryableException extends RuntimeException {
    public RetryableException(String message) {
        super(message);
    }
}
