# Rate-Limited Task Queue

A lightweight, dependency-free Java 17+ rate-limited task queue and retry worker library with token-bucket rate limiting, exponential backoff retries with jitter, delayed re-queuing, and dead-letter queue tracking.

## Features

- **Token-Bucket Rate Limiting**: Enforces burst capacity and continuous nanosecond-precision token refills across concurrent worker threads.
- **Configurable Retry Policy**: Supports capped exponential backoff with optional random jitter and retry limits.
- **Delayed Scheduling & Dead-Letter Queue**: Uses `DelayQueue` to schedule initial and retried tasks, and moves tasks that exhaust retries into a dead-letter queue.
- **Graceful Lifecycle Management**: Supports starting worker pools, rejecting submissions after shutdown, awaiting idle state, and graceful or immediate termination.
- **Zero External Dependencies**: Built entirely with standard JDK concurrency primitives (`java.util.concurrent`).

## Folder Layout (`src`)

```text
src/
├── main/
│   └── java/
│       └── com/
│           └── example/
│               └── queue/
│                   ├── MainDemo.java
│                   ├── RetryPolicy.java
│                   ├── Task.java
│                   ├── TaskQueueWorker.java
│                   ├── TaskStatus.java
│                   └── TokenBucketRateLimiter.java
└── test/
    └── java/
        └── com/
            └── example/
                └── queue/
                    └── QueueAndLimiterTest.java
```

## Classes

All classes belong to the `com.example.queue` package.

### Main Sources (`src/main/java/com/example/queue`)

- **`TaskStatus`**: Enum defining the lifecycle states of a task: `PENDING`, `RUNNING`, `RETRYING`, `COMPLETED`, and `DEAD_LETTER`.
- **`Task`**: Implements `java.util.concurrent.Delayed`. Encapsulates a task `id`, `payload`, `Runnable` action, attempt counter (`getAttempts()`, `incrementAttempts()`), current `TaskStatus`, and scheduled availability time (`scheduleAfter(...)`, `getDelay(...)`, `compareTo(...)`) for `DelayQueue` ordering.
- **`TokenBucketRateLimiter`**: Thread-safe rate limiter backed by `ReentrantLock` and `Condition`. Configured with a positive burst `capacity` and `refillTokensPerSecond`, exposing non-blocking `tryAcquire()` and blocking interruptible `acquire()`.
- **`RetryPolicy`**: Defines retry limits and backoff calculation (`maxRetries`, `baseDelayMillis`, `maxDelayMillis`, `jitterFactor` in `[0.0, 1.0]`). Validates arguments, checks eligibility via `canRetry(int attempts)`, and computes capped exponential delays with optional symmetric jitter via `computeBackoffMillis(int attempt)`.
- **`TaskQueueWorker`**: Coordinates a pool of named worker threads (`task-worker-1`, ...), a `DelayQueue<Task>` for pending/retrying tasks, and a `ConcurrentLinkedQueue<Task>` dead-letter queue. Acquires a rate-limiter token before each attempt, retries failed `RuntimeException` executions according to `RetryPolicy`, moves exhausted tasks to `DEAD_LETTER`, and provides lifecycle (`start()`, `submit(Task)`, `shutdown()`, `shutdownNow()`, `awaitIdle(...)`, `awaitTermination(...)`) and inspection (`getCompletedCount()`, `getDeadLetterCount()`, `getPendingCount()`, `getDeadLetterTasks()`) methods.
- **`MainDemo`**: Executable demonstration configuring a `TokenBucketRateLimiter(3, 5.0)`, `RetryPolicy(2, 50L, 400L, 0.1)`, and `TaskQueueWorker` with 2 workers. Submits 4 normal tasks, 1 flaky task (succeeds on attempt 3), and 1 failing task (exhausts retries and moves to `DEAD_LETTER`), then prints an execution summary.

### Test Sources (`src/test/java/com/example/queue`)

- **`QueueAndLimiterTest`**: Standalone test suite using Java `assert` statements (run with `-ea`) covering:
  - Token bucket burst capacity, refill timing, and constructor validation
  - Retry policy backoff math, jitter bounds, and constructor validation
  - Worker execution for successful, retried, and dead-letter tasks
  - End-to-end rate limiting enforcement across concurrent workers
  - Rejecting task submissions (`IllegalStateException`) after `shutdown()`

## Building and Running (PowerShell)

Requires **JDK 17 or later** (`javac` and `java` on `PATH`). Run these commands from the repository root (`rate-limited-task-queue`).

### 1. Compile main and test sources

```powershell
New-Item -ItemType Directory -Force -Path target\classes | Out-Null
javac --release 17 -d target\classes (Get-ChildItem -Path src -Recurse -Filter *.java | ForEach-Object FullName)
```

To compile only the main sources (excluding tests):

```powershell
New-Item -ItemType Directory -Force -Path target\classes | Out-Null
javac --release 17 -d target\classes (Get-ChildItem -Path src\main\java -Recurse -Filter *.java | ForEach-Object FullName)
```

### 2. Run the demo

```powershell
java -cp target\classes com.example.queue.MainDemo
```

### 3. Run the tests

Enable assertions with `-ea` so the `assert` checks in `QueueAndLimiterTest` are evaluated:

```powershell
java -ea -cp target\classes com.example.queue.QueueAndLimiterTest
```
