package com.example.queue;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class MainDemo {
    public static void main(String[] args) throws InterruptedException {
        TokenBucketRateLimiter rateLimiter = new TokenBucketRateLimiter(3, 5.0);
        RetryPolicy retryPolicy = new RetryPolicy(2, 50L, 400L, 0.1);
        TaskQueueWorker worker = new TaskQueueWorker(rateLimiter, retryPolicy, 2);

        List<Task> submitted = new ArrayList<>();
        long startNanos = System.nanoTime();
        worker.start();

        for (int i = 1; i <= 4; i++) {
            final String id = "ok-" + i;
            Task task = new Task(id, "payload-" + i, () ->
                System.out.printf("[%s] Executed on %s%n", id, Thread.currentThread().getName())
            );
            submitted.add(task);
            worker.submit(task);
        }

        AtomicInteger flakyCounter = new AtomicInteger(0);
        Task flakyTask = new Task("flaky-1", "transient-error", () -> {
            int attempt = flakyCounter.incrementAndGet();
            if (attempt < 3) {
                System.out.printf("[flaky-1] Transient failure on attempt %d%n", attempt);
                throw new RuntimeException("Transient network timeout");
            }
            System.out.printf("[flaky-1] Succeeded on attempt %d%n", attempt);
        });
        submitted.add(flakyTask);
        worker.submit(flakyTask);

        Task fatalTask = new Task("fatal-1", "bad-payload", () -> {
            System.out.println("[fatal-1] Permanent failure");
            throw new IllegalStateException("Corrupt payload");
        });
        submitted.add(fatalTask);
        worker.submit(fatalTask);

        worker.shutdown();
        boolean terminated = worker.awaitTermination(10, TimeUnit.SECONDS);
        long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);

        System.out.println("--- Summary ---");
        System.out.printf("Terminated cleanly: %s (elapsed: %d ms)%n", terminated, elapsedMillis);
        System.out.printf("Completed: %d, Dead-letter: %d, Pending: %d%n",
            worker.getCompletedCount(), worker.getDeadLetterCount(), worker.getPendingCount());
        for (Task task : submitted) {
            System.out.printf("Task %-8s | status=%-11s | attempts=%d%n",
                task.getId(), task.getStatus(), task.getAttempts());
        }
    }
}
