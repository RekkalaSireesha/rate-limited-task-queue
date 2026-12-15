package com.example.queue;

import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

public class TokenBucketRateLimiter {
    private static final long NANOS_PER_SECOND = 1_000_000_000L;

    private final long capacity;
    private final double refillTokensPerSecond;
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition tokenAvailable = lock.newCondition();

    private double tokens;
    private long lastRefillNanos;

    public TokenBucketRateLimiter(long capacity, double refillTokensPerSecond) {
        if (capacity <= 0) {
            throw new IllegalArgumentException("capacity must be positive");
        }
        if (refillTokensPerSecond <= 0 || Double.isNaN(refillTokensPerSecond) || Double.isInfinite(refillTokensPerSecond)) {
            throw new IllegalArgumentException("refillTokensPerSecond must be finite and positive");
        }
        this.capacity = capacity;
        this.refillTokensPerSecond = refillTokensPerSecond;
        this.tokens = capacity;
        this.lastRefillNanos = System.nanoTime();
    }

    public long getCapacity() {
        return capacity;
    }

    public double getRefillTokensPerSecond() {
        return refillTokensPerSecond;
    }

    public boolean tryAcquire() {
        lock.lock();
        try {
            refill();
            if (tokens >= 1.0) {
                tokens -= 1.0;
                return true;
            }
            return false;
        } finally {
            lock.unlock();
        }
    }

    public void acquire() throws InterruptedException {
        lock.lockInterruptibly();
        try {
            while (true) {
                refill();
                if (tokens >= 1.0) {
                    tokens -= 1.0;
                    return;
                }
                double deficit = 1.0 - tokens;
                long waitNanos = Math.max(1L, (long) Math.ceil((deficit / refillTokensPerSecond) * NANOS_PER_SECOND));
                tokenAvailable.awaitNanos(waitNanos);
            }
        } finally {
            lock.unlock();
        }
    }

    private void refill() {
        long now = System.nanoTime();
        long elapsedNanos = now - lastRefillNanos;
        if (elapsedNanos > 0) {
            double addedTokens = ((double) elapsedNanos / NANOS_PER_SECOND) * refillTokensPerSecond;
            tokens = Math.min((double) capacity, tokens + addedTokens);
            lastRefillNanos = now;
        }
    }
}
