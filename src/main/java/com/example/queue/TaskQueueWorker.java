package com.example.queue;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.DelayQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

public class TaskQueueWorker {
    private final DelayQueue<Task> delayQueue = new DelayQueue<>();
    private final ConcurrentLinkedQueue<Task> deadLetterQueue = new ConcurrentLinkedQueue<>();
    private final TokenBucketRateLimiter rateLimiter;
    private final RetryPolicy retryPolicy;
    private final int workerCount;

    private final List<Thread> workers = new ArrayList<>();
    private final AtomicBoolean started = new AtomicBoolean(false);
    private final AtomicBoolean shutdownRequested = new AtomicBoolean(false);
    private final AtomicBoolean stopped = new AtomicBoolean(false);

    private final AtomicInteger pendingCount = new AtomicInteger(0);
    private final AtomicInteger completedCount = new AtomicInteger(0);

    private final ReentrantLock stateLock = new ReentrantLock();
    private final Condition idleCondition = stateLock.newCondition();

    public TaskQueueWorker(TokenBucketRateLimiter rateLimiter, RetryPolicy retryPolicy, int workerCount) {
        this.rateLimiter = Objects.requireNonNull(rateLimiter, "rateLimiter must not be null");
        this.retryPolicy = Objects.requireNonNull(retryPolicy, "retryPolicy must not be null");
        if (workerCount <= 0) {
            throw new IllegalArgumentException("workerCount must be positive");
        }
        this.workerCount = workerCount;
    }

    public void start() {
        if (!started.compareAndSet(false, true)) {
            return;
        }
        stateLock.lock();
        try {
            for (int i = 0; i < workerCount; i++) {
                Thread worker = new Thread(this::runWorkerLoop, "task-worker-" + (i + 1));
                workers.add(worker);
                worker.start();
            }
        } finally {
            stateLock.unlock();
        }
    }

    public void submit(Task task) {
        Objects.requireNonNull(task, "task must not be null");
        stateLock.lock();
        try {
            if (shutdownRequested.get() || stopped.get()) {
                throw new IllegalStateException("Cannot submit task after worker shutdown");
            }
            task.setStatus(TaskStatus.PENDING);
            pendingCount.incrementAndGet();
            delayQueue.offer(task);
        } finally {
            stateLock.unlock();
        }
    }

    public void shutdown() {
        stateLock.lock();
        try {
            shutdownRequested.set(true);
            idleCondition.signalAll();
        } finally {
            stateLock.unlock();
        }
    }

    public void shutdownNow() {
        stateLock.lock();
        try {
            shutdownRequested.set(true);
            stopped.set(true);
            for (Thread worker : workers) {
                worker.interrupt();
            }
            idleCondition.signalAll();
        } finally {
            stateLock.unlock();
        }
    }

    public boolean awaitIdle(long timeout, TimeUnit unit) throws InterruptedException {
        Objects.requireNonNull(unit, "unit must not be null");
        long remainingNanos = unit.toNanos(Math.max(0L, timeout));
        stateLock.lock();
        try {
            while (pendingCount.get() > 0 && !stopped.get()) {
                if (remainingNanos <= 0L) {
                    return false;
                }
                remainingNanos = idleCondition.awaitNanos(remainingNanos);
            }
            return pendingCount.get() == 0;
        } finally {
            stateLock.unlock();
        }
    }

    public boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
        Objects.requireNonNull(unit, "unit must not be null");
        long deadlineNanos = System.nanoTime() + unit.toNanos(Math.max(0L, timeout));
        List<Thread> snapshot;
        stateLock.lock();
        try {
            snapshot = new ArrayList<>(workers);
        } finally {
            stateLock.unlock();
        }
        for (Thread worker : snapshot) {
            long remainingNanos = deadlineNanos - System.nanoTime();
            if (remainingNanos <= 0L) {
                if (worker.isAlive()) {
                    return false;
                }
                continue;
            }
            long millis = remainingNanos / 1_000_000L;
            int nanos = (int) (remainingNanos % 1_000_000L);
            worker.join(millis, nanos);
            if (worker.isAlive()) {
                return false;
            }
        }
        return true;
    }

    public List<Task> getDeadLetterTasks() {
        return Collections.unmodifiableList(new ArrayList<>(deadLetterQueue));
    }

    public int getCompletedCount() {
        return completedCount.get();
    }

    public int getDeadLetterCount() {
        return deadLetterQueue.size();
    }

    public int getPendingCount() {
        return pendingCount.get();
    }

    private void runWorkerLoop() {
        while (!stopped.get() && !Thread.currentThread().isInterrupted()) {
            if (shutdownRequested.get() && pendingCount.get() == 0) {
                break;
            }
            try {
                Task task = delayQueue.poll(25, TimeUnit.MILLISECONDS);
                if (task == null) {
                    continue;
                }
                processTask(task);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
    }

    private void processTask(Task task) throws InterruptedException {
        rateLimiter.acquire();
        task.setStatus(TaskStatus.RUNNING);
        int attempt = task.incrementAttempts();
        try {
            task.getAction().run();
            task.setStatus(TaskStatus.COMPLETED);
            completedCount.incrementAndGet();
            markTaskFinished();
        } catch (RuntimeException e) {
            if (retryPolicy.canRetry(attempt)) {
                long backoffMillis = retryPolicy.computeBackoffMillis(attempt);
                task.setStatus(TaskStatus.RETRYING);
                task.scheduleAfter(backoffMillis);
                delayQueue.offer(task);
            } else {
                task.setStatus(TaskStatus.DEAD_LETTER);
                deadLetterQueue.add(task);
                markTaskFinished();
            }
        }
    }

    private void markTaskFinished() {
        if (pendingCount.decrementAndGet() == 0) {
            stateLock.lock();
            try {
                idleCondition.signalAll();
            } finally {
                stateLock.unlock();
            }
        }
    }
}
