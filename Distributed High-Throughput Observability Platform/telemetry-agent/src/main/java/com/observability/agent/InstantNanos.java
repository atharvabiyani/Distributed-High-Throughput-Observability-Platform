package com.observability.agent;

import java.time.Instant;

final class InstantNanos {
    private InstantNanos() {}

    static long toEpochNanos(Instant t) {
        if (t == null) {
            return 0L;
        }
        return Math.addExact(
                Math.multiplyExact(t.getEpochSecond(), 1_000_000_000L),
                t.getNano());
    }
}
