package com.observability.agent;

import jdk.jfr.consumer.RecordedEvent;
import jdk.jfr.consumer.RecordedObject;

/**
 * Copies primitive fields from JFR events into pooled {@link PendingJfrEvent} slots. Keeps the
 * {@link jdk.jfr.consumer.EventStream} callback minimal (no Avro / Kafka work here).
 */
final class JfrEventBridge {

    static final String CPU = "jdk.CPULoad";
    static final String HEAP = "jdk.GCHeapSummary";

    private JfrEventBridge() {}

    static void copyCpuLoad(RecordedEvent e, PendingJfrEvent p) {
        p.clear();
        p.eventName = CPU;
        p.startTimeNanos = InstantNanos.toEpochNanos(e.getStartTime());
        p.endTimeNanos = InstantNanos.toEpochNanos(e.getEndTime());
        p.jvmUser = e.getDouble("jvmUser");
        p.jvmSystem = e.getDouble("jvmSystem");
        p.machineTotal = e.getDouble("machineTotal");
        p.flags = 1;
    }

    static void copyGcHeapSummary(RecordedEvent e, PendingJfrEvent p) {
        p.clear();
        p.eventName = HEAP;
        p.startTimeNanos = InstantNanos.toEpochNanos(e.getStartTime());
        p.endTimeNanos = InstantNanos.toEpochNanos(e.getEndTime());
        p.flags = 2;
        if (e.hasField("gcId")) {
            p.gcId = e.getLong("gcId");
        }
        if (e.hasField("heapUsed")) {
            p.heapUsed = e.getLong("heapUsed");
        }
        Object hs = e.hasField("heapSpace") ? e.getValue("heapSpace") : null;
        if (hs instanceof RecordedObject ro) {
            if (ro.hasField("used")) {
                p.heapUsed = ro.getLong("used");
            }
            if (ro.hasField("committed")) {
                p.heapCommitted = ro.getLong("committed");
                p.heapCommittedSet = true;
            }
        }
    }
}
