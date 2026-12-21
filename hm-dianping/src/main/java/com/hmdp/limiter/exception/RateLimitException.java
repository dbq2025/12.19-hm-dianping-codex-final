package com.hmdp.limiter.exception;

public class RateLimitException extends RuntimeException {
    private final long retrySeconds;

    public RateLimitException(String message, long retrySeconds) {
        super(message);
        this.retrySeconds = retrySeconds;
    }

    public long getRetrySeconds() {
        return retrySeconds;
    }
}
