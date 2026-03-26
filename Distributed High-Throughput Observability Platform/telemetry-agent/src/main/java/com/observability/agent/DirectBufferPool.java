package com.observability.agent;

import java.nio.ByteBuffer;
import java.util.ArrayDeque;

/**
 * Pool of direct {@link ByteBuffer} slices for serialized Avro payloads and wire frames.
 * <p>
 * Uses only public NIO APIs. For zero-copy or off-heap allocation tied to JFR-safe lifetimes,
 * the JDK also exposes {@code jdk.internal.misc.Unsafe} and {@code jdk.internal.misc.VM}
 * (see {@code jdk.internal.*}); those require {@code --add-opens} and are omitted here to keep
 * the agent portable while still avoiding repeated heap {@code byte[]} growth in the hot path.
 */
public final class DirectBufferPool {

    private final int bufferCapacity;
    private final ArrayDeque<ByteBuffer> free = new ArrayDeque<>();

    public DirectBufferPool(int bufferCapacity, int preallocate) {
        this.bufferCapacity = bufferCapacity;
        for (int i = 0; i < preallocate; i++) {
            free.addLast(ByteBuffer.allocateDirect(bufferCapacity));
        }
    }

    public ByteBuffer acquire() {
        ByteBuffer b = free.pollLast();
        if (b == null) {
            b = ByteBuffer.allocateDirect(bufferCapacity);
        } else {
            b.clear();
        }
        return b;
    }

    public void release(ByteBuffer b) {
        if (b == null || !b.isDirect()) {
            return;
        }
        b.clear();
        free.addLast(b);
    }
}
