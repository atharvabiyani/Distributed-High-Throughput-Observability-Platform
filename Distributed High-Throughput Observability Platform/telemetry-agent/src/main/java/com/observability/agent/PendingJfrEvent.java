package com.observability.agent;

/**
 * Pre-allocated slot copied from {@link jdk.jfr.consumer.RecordedEvent} outside the JFR delivery
 * thread to keep the handler allocation-free in the steady state.
 */
final class PendingJfrEvent {
    String eventName;
    long startTimeNanos;
    long endTimeNanos;
    double jvmUser;
    double jvmSystem;
    double machineTotal;
    long gcId;
    long heapUsed;
    long heapCommitted;
    boolean heapCommittedSet;
    byte flags; // bit0 cpu, bit1 heap

    void clear() {
        eventName = null;
        startTimeNanos = 0L;
        endTimeNanos = 0L;
        jvmUser = jvmSystem = machineTotal = 0d;
        gcId = heapUsed = heapCommitted = 0L;
        heapCommittedSet = false;
        flags = 0;
    }

    boolean hasCpu() {
        return (flags & 1) != 0;
    }

    boolean hasHeap() {
        return (flags & 2) != 0;
    }
}
