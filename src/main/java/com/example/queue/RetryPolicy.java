package com.example.queue;

import java.util.concurrent.ThreadLocalRandom;

public class RetryPolicy {
    private final int maxRetries;
    private final long baseDelayMillis;
    private final long maxDelayMillis;
    private final double jitterFactor;

    public RetryPolicy(int maxRetries, long baseDelayMillis, long maxDelayMillis, double jitterFactor) {
        if (maxRetries < 0) {
            throw new IllegalArgumentException("maxRetries must be non-negative");
        }
        if (baseDelayMillis < 0) {
            throw new IllegalArgumentException("baseDelayMillis must be non-negative");
        }
        if (maxDelayMillis < baseDelayMillis) {
            throw new IllegalArgumentException("maxDelayMillis must be >= baseDelayMillis");
        }
        if (jitterFactor < 0.0 || jitterFactor > 1.0 || Double.isNaN(jitterFactor)) {
            throw new IllegalArgumentException("jitterFactor must be between 0.0 and 1.0");
        }
        this.maxRetries = maxRetries;
        this.baseDelayMillis = baseDelayMillis;
        this.maxDelayMillis = maxDelayMillis;
        this.jitterFactor = jitterFactor;
    }

    public int getMaxRetries() {
        return maxRetries;
    }

    public long getBaseDelayMillis() {
        return baseDelayMillis;
    }

    public long getMaxDelayMillis() {
        return maxDelayMillis;
    }

    public double getJitterFactor() {
        return jitterFactor;
    }

    public boolean canRetry(int attempts) {
        return attempts <= maxRetries;
    }

    public long computeBackoffMillis(int attempt) {
        int exponent = Math.max(0, attempt - 1);
        double rawDelay = baseDelayMillis * Math.pow(2.0, exponent);
        long cappedDelay = (long) Math.min((double) maxDelayMillis, rawDelay);
        if (jitterFactor == 0.0 || cappedDelay == 0L) {
            return cappedDelay;
        }
        double randomMultiplier = 1.0 + ((ThreadLocalRandom.current().nextDouble() * 2.0) - 1.0) * jitterFactor;
        long jittered = Math.round(cappedDelay * randomMultiplier);
        return Math.max(0L, Math.min(maxDelayMillis, jittered));
    }
}
