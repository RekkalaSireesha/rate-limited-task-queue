package com.example.queue;

public enum TaskStatus {
    PENDING,
    RUNNING,
    RETRYING,
    COMPLETED,
    DEAD_LETTER
}
