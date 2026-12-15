package com.example.queue;

import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class QueueAndLimiterTest {
    public static void main(String[] args) throws InterruptedException {
        testTokenBucketBurstAndRefill();
        testRetryPolicyBackoffAndValidation();
        testWorkerSuccessRetryAndDeadLetter();
        testWorkerRateLimitingEnforcement();
        testRejectSubmitAfterShutdown();
        System.out.println("All QueueAndLimiterTest assertions passed.");
    }

    private static void testTokenBucketBurstAndRefill() throws InterruptedException {
        TokenBucketRateLimiter limiter = new TokenBucketRateLimiter(2, 10.0);
        assert limiter.getCapacity() == 2;
        assert limiter.getRefillTokensPerSecond() == 10.0;

        assert limiter.tryAcquire() : "First burst token should succeed";
        assert limiter.tryAcquire() : "Second burst token should succeed";
        assert !limiter.tryAcquire() : "Third immediate acquire should fail when empty";

        Thread.sleep(150);
        assert limiter.tryAcquire() : "Token should be refilled after waiting";

        boolean threwInvalidCapacity = false;
        try {
            new TokenBucketRateLimiter(0, 1.0);
        } catch (IllegalArgumentException expected) {
            threwInvalidCapacity = true;
        }
        assert threwInvalidCapacity : "Zero capacity must throw IllegalArgumentException";
        System.out.println("PASS: testTokenBucketBurstAndRefill");
    }

    private static void testRetryPolicyBackoffAndValidation() {
        RetryPolicy policy = new RetryPolicy(2, 50L, 120L, 0.0);
        assert policy.canRetry(1) : "Attempt 1 should be retryable when maxRetries=2";
        assert policy.canRetry(2) : "Attempt 2 should be retryable when maxRetries=2";
        assert !policy.canRetry(3) : "Attempt 3 should not be retryable when maxRetries=2";

        assert policy.computeBackoffMillis(1) == 50L : "Attempt 1 backoff should equal base delay";
        assert policy.computeBackoffMillis(2) == 100L : "Attempt 2 backoff should double";
        assert policy.computeBackoffMillis(3) == 120L : "Attempt 3 backoff should cap at maxDelayMillis";

        RetryPolicy jittered = new RetryPolicy(3, 100L, 200L, 0.25);
        for (int i = 0; i < 20; i++) {
            long delay = jittered.computeBackoffMillis(1);
            assert delay >= 75L && delay <= 125L : "Jittered delay out of expected range: " + delay;
        }

        boolean threwInvalidMaxDelay = false;
        try {
            new RetryPolicy(1, 100L, 50L, 0.0);
        } catch (IllegalArgumentException expected) {
            threwInvalidMaxDelay = true;
        }
        assert threwInvalidMaxDelay : "maxDelayMillis < baseDelayMillis must throw IllegalArgumentException";
        System.out.println("PASS: testRetryPolicyBackoffAndValidation");
    }

    private static void testWorkerSuccessRetryAndDeadLetter() throws InterruptedException {
        TokenBucketRateLimiter limiter = new TokenBucketRateLimiter(10, 100.0);
        RetryPolicy retryPolicy = new RetryPolicy(2, 20L, 100L, 0.0);
        TaskQueueWorker worker = new TaskQueueWorker(limiter, retryPolicy, 2);
        worker.start();

        Task okTask = new Task("t-ok", "ok", () -> {});

        AtomicInteger flakyRuns = new AtomicInteger(0);
        Task retryTask = new Task("t-retry", "retry", () -> {
            if (flakyRuns.incrementAndGet() <= 2) {
                throw new RuntimeException("transient failure");
            }
        });

        Task deadTask = new Task("t-dead", "dead", () -> {
            throw new RuntimeException("permanent failure");
        });

        worker.submit(okTask);
        worker.submit(retryTask);
        worker.submit(deadTask);

        worker.shutdown();
        boolean terminated = worker.awaitTermination(5, TimeUnit.SECONDS);
        assert terminated : "Worker should terminate cleanly";

        assert okTask.getStatus() == TaskStatus.COMPLETED : "okTask should complete";
        assert okTask.getAttempts() == 1 : "okTask should take 1 attempt";

        assert retryTask.getStatus() == TaskStatus.COMPLETED : "retryTask should complete after retries";
        assert retryTask.getAttempts() == 3 : "retryTask should take 3 attempts";

        assert deadTask.getStatus() == TaskStatus.DEAD_LETTER : "deadTask should move to dead-letter";
        assert deadTask.getAttempts() == 3 : "deadTask should exhaust initial + 2 retries";

        List<Task> dlq = worker.getDeadLetterTasks();
        assert dlq.size() == 1 && dlq.get(0) == deadTask : "Dead-letter queue should contain deadTask";
        assert worker.getCompletedCount() == 2 : "Expected 2 completed tasks";
        assert worker.getDeadLetterCount() == 1 : "Expected 1 dead-letter task";
        assert worker.getPendingCount() == 0 : "Expected 0 pending tasks";
        System.out.println("PASS: testWorkerSuccessRetryAndDeadLetter");
    }

    private static void testWorkerRateLimitingEnforcement() throws InterruptedException {
        TokenBucketRateLimiter limiter = new TokenBucketRateLimiter(2, 10.0);
        RetryPolicy retryPolicy = new RetryPolicy(0, 0L, 0L, 0.0);
        TaskQueueWorker worker = new TaskQueueWorker(limiter, retryPolicy, 2);
        worker.start();

        long startNanos = System.nanoTime();
        for (int i = 0; i < 5; i++) {
            worker.submit(new Task("rate-" + i, "payload", () -> {}));
        }

        worker.shutdown();
        boolean terminated = worker.awaitTermination(5, TimeUnit.SECONDS);
        long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);

        assert terminated : "Worker should terminate cleanly";
        assert worker.getCompletedCount() == 5 : "All 5 tasks should complete";
        assert elapsedMillis >= 220 : "5 tasks at 10 tokens/s with capacity 2 should take >= 220ms, took " + elapsedMillis + "ms";
        System.out.println("PASS: testWorkerRateLimitingEnforcement");
    }

    private static void testRejectSubmitAfterShutdown() throws InterruptedException {
        TokenBucketRateLimiter limiter = new TokenBucketRateLimiter(1, 10.0);
        RetryPolicy retryPolicy = new RetryPolicy(0, 0L, 0L, 0.0);
        TaskQueueWorker worker = new TaskQueueWorker(limiter, retryPolicy, 1);
        worker.start();
        worker.shutdown();
        assert worker.awaitTermination(2, TimeUnit.SECONDS) : "Worker should terminate";

        boolean rejected = false;
        try {
            worker.submit(new Task("after-shutdown", "payload", () -> {}));
        } catch (IllegalStateException expected) {
            rejected = true;
        }
        assert rejected : "Submitting after shutdown must throw IllegalStateException";
        System.out.println("PASS: testRejectSubmitAfterShutdown");
    }
}
