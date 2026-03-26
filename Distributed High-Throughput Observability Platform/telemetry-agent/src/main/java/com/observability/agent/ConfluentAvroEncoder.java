package com.observability.agent;

import io.confluent.kafka.schemaregistry.avro.AvroSchema;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.EncoderFactory;

/**
 * Registers the writer schema once, then encodes {@link PendingJfrEvent} as Avro and prefixes the
 * Confluent wire format (magic byte + schema id). Reuses Avro binary encoder and payload / wire
 * {@link ByteArrayOutputStream} buffers to avoid per-event buffer growth after warmup.
 */
final class ConfluentAvroEncoder implements AutoCloseable {

    private static final byte MAGIC = 0x0;

    private final Schema schema;
    private final GenericDatumWriter<GenericRecord> writer;
    private final GenericData.Record reusable;
    private final ByteArrayOutputStream payloadOut;
    private final ByteArrayOutputStream wireOut;
    private BinaryEncoder encoder;
    private final SchemaRegistryClient registry;
    private final String subject;
    private final int schemaId;

    ConfluentAvroEncoder(Schema schema, SchemaRegistryClient registry, String subject, int payloadCap, int wireCap)
            throws Exception {
        this.schema = schema;
        this.registry = registry;
        this.subject = subject;
        this.writer = new GenericDatumWriter<>(schema);
        this.reusable = new GenericData.Record(schema);
        this.payloadOut = new ByteArrayOutputStream(payloadCap);
        this.wireOut = new ByteArrayOutputStream(wireCap);
        this.encoder = EncoderFactory.get().binaryEncoder(payloadOut, null);
        this.schemaId = registry.register(subject, new AvroSchema(schema.toString()));
    }

    byte[] encode(PendingJfrEvent p) throws IOException {
        fillRecord(p);
        payloadOut.reset();
        encoder = EncoderFactory.get().binaryEncoder(payloadOut, encoder);
        writer.write(reusable, encoder);
        encoder.flush();

        wireOut.reset();
        wireOut.write(MAGIC);
        wireOut.write((schemaId >>> 24) & 0xFF);
        wireOut.write((schemaId >>> 16) & 0xFF);
        wireOut.write((schemaId >>> 8) & 0xFF);
        wireOut.write(schemaId & 0xFF);
        payloadOut.writeTo(wireOut);
        return wireOut.toByteArray();
    }

    private void fillRecord(PendingJfrEvent p) {
        reusable.put("eventName", p.eventName);
        reusable.put("startTimeNanos", p.startTimeNanos);
        reusable.put("endTimeNanos", p.endTimeNanos);
        if (p.hasCpu()) {
            reusable.put("jvmUser", Double.valueOf(p.jvmUser));
            reusable.put("jvmSystem", Double.valueOf(p.jvmSystem));
            reusable.put("machineTotal", Double.valueOf(p.machineTotal));
            reusable.put("gcId", null);
            reusable.put("heapUsed", null);
            reusable.put("heapCommitted", null);
        } else {
            reusable.put("jvmUser", null);
            reusable.put("jvmSystem", null);
            reusable.put("machineTotal", null);
            reusable.put("gcId", Long.valueOf(p.gcId));
            reusable.put("heapUsed", Long.valueOf(p.heapUsed));
            reusable.put("heapCommitted", p.heapCommittedSet ? Long.valueOf(p.heapCommitted) : null);
        }
    }

    @Override
    public void close() throws Exception {
        registry.close();
    }

    static Schema loadSchema() throws IOException {
        try (var in = ConfluentAvroEncoder.class.getResourceAsStream("/avro/JfrTelemetry.avsc")) {
            if (in == null) {
                throw new IOException("missing /avro/JfrTelemetry.avsc");
            }
            byte[] raw = in.readAllBytes();
            return new Schema.Parser().parse(new String(raw, StandardCharsets.UTF_8));
        }
    }
}
