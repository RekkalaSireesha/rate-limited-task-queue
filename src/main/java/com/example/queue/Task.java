package com.example.queue;

import java.util.Objects;
import java.util.concurrent.Delayed;
import java.util.concurrent.TimeUnit;

public class Task implements Delayed {
    private final String id;
    private final String payload;
    private final Runnable action;
    private int attempts;
    private volatile TaskStatus status;
    private volatile long availableAtNanos;

    public Task(String id, String payload, Runnable action) {
        this.id = Objects.requireNonNull(id, "id must not be null");
        this.payload = payload;
        this.action = Objects.requireNonNull(action, "action must not be null");
        this.attempts = 0;
        this.status = TaskStatus.PENDING;
        this.availableAtNanos = System.nanoTime();
    }

    public String getId() {
        return id;
    }

    public String getPayload() {
        return payload;
    }

    public Runnable getAction() {
        return action;
    }

    public synchronized int getAttempts() {
        return attempts;
    }

    public synchronized int incrementAttempts() {
        return ++attempts;
    }

    public TaskStatus getStatus() {
        return status;
    }

    public void setStatus(TaskStatus status) {
        this.status = Objects.requireNonNull(status, "status must not be null");
    }

    public void scheduleAfter(long delayMillis) {
        scheduleAfter(delayMillis, TimeUnit.MILLISECONDS);
    }

    public void scheduleAfter(long delay, TimeUnit unit) {
        Objects.requireNonNull(unit, "unit must not be null");
        long clampedDelay = Math.max(0L, delay);
        this.availableAtNanos = System.nanoTime() + unit.toNanos(clampedDelay);
    }

    @Override
    public long getDelay(TimeUnit unit) {
        long remainingNanos = availableAtNanos - System.nanoTime();
        return unit.convert(remainingNanos, TimeUnit.NANOSECONDS);
    }

    @Override
    public int compareTo(Delayed other) {
        if (other == this) {
            return 0;
        }
        if (other instanceof Task otherTask) {
            long diff = this.availableAtNanos - otherTask.availableAtNanos;
            return Long.compare(diff, 0L);
        }
        return Long.compare(getDelay(TimeUnit.NANOSECONDS), other.getDelay(TimeUnit.NANOSECONDS));
    }
}
