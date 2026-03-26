package com.observability.agent;

import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicLong;
import jdk.jfr.consumer.RecordingStream;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;

/**
 * JFR {@link RecordingStream} agent: samples {@code jdk.CPULoad} on a configurable period and streams
 * {@code jdk.GCHeapSummary} as emitted. Events are queued into a bounded queue, serialized off the
 * JFR thread with reused Avro buffers, and produced to Kafka using producer-side batching
 * ({@code linger.ms} / {@code batch.size}) to keep CPU overhead low.
 *
 * <p>Observes the JVM that runs this process. To monitor a different service JVM, embed or attach
 * equivalent {@code RecordingStream} logic in that process (or use remote JFR), not a sidecar.
 */
public final class TelemetryAgent {

    private TelemetryAgent() {}

    public static void main(String[] args) throws Exception {
        String bootstrap = getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092");
        String srUrl = getenv("SCHEMA_REGISTRY_URL", "http://localhost:18081");
        String topic = getenv("KAFKA_TOPIC", "telemetry_stream");
        int cpuPeriodMs = parseIntEnv("CPU_PERIOD_MS", 1000);
        int queueCap = parseIntEnv("QUEUE_CAPACITY", 4096);
        int poolPrealloc = parseIntEnv("POOL_PREALLOC", 512);

        List<String> srUrls = splitUrls(srUrl);
        SchemaRegistryClient registry = new CachedSchemaRegistryClient(srUrls, 128);
        var schema = ConfluentAvroEncoder.loadSchema();
        String subject = topic + "-value";
        ConfluentAvroEncoder encoder = new ConfluentAvroEncoder(schema, registry, subject, 512, 2048);
        KafkaProducer<String, byte[]> producer = new KafkaProducer<>(producerProps(bootstrap));

        ConcurrentLinkedQueue<PendingJfrEvent> pool = new ConcurrentLinkedQueue<>();
        for (int i = 0; i < poolPrealloc; i++) {
            pool.add(new PendingJfrEvent());
        }
        ArrayBlockingQueue<PendingJfrEvent> pending = new ArrayBlockingQueue<>(queueCap);
        AtomicLong dropped = new AtomicLong();

        Thread sender =
                new Thread(
                        () -> runSender(encoder, producer, topic, pending, pool, dropped),
                        "kafka-jfr-sender");
        sender.setDaemon(false);
        sender.start();

        CountDownLatch exited = new CountDownLatch(1);
        RecordingStream rs = new RecordingStream();
        rs.enable(JfrEventBridge.CPU).withPeriod(Duration.ofMillis(cpuPeriodMs));
        rs.enable(JfrEventBridge.HEAP);
        rs.onEvent(JfrEventBridge.CPU, e -> enqueueCopy(e, true, pool, pending, dropped));
        rs.onEvent(JfrEventBridge.HEAP, e -> enqueueCopy(e, false, pool, pending, dropped));

        Runtime.getRuntime()
                .addShutdownHook(
                        new Thread(
                                () -> {
                                    try {
                                        rs.close();
                                    } catch (Exception ignored) {
                                    }
                                    sender.interrupt();
                                    try {
                                        sender.join(10_000);
                                    } catch (InterruptedException e) {
                                        Thread.currentThread().interrupt();
                                    }
                                    producer.flush();
                                    producer.close(Duration.ofSeconds(15));
                                    try {
                                        encoder.close();
                                    } catch (Exception ignored) {
                                    }
                                    exited.countDown();
                                },
                                "telemetry-shutdown"));

        rs.startAsync();
        exited.await();
    }

    private static void runSender(
            ConfluentAvroEncoder encoder,
            KafkaProducer<String, byte[]> producer,
            String topic,
            ArrayBlockingQueue<PendingJfrEvent> pending,
            ConcurrentLinkedQueue<PendingJfrEvent> pool,
            AtomicLong dropped) {
        while (!Thread.currentThread().isInterrupted()) {
            PendingJfrEvent p;
            try {
                p = pending.take();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
            try {
                byte[] value = encoder.encode(p);
                producer.send(new ProducerRecord<>(topic, value), (m, err) -> {
                    if (err != null) {
                        // Avoid hot logging; rely on metrics / external monitoring in production.
                        err.printStackTrace();
                    }
                });
            } catch (Exception ex) {
                ex.printStackTrace();
            } finally {
                p.clear();
                pool.offer(p);
            }
        }
        long d = dropped.get();
        if (d > 0) {
            System.err.println("telemetry-agent: dropped " + d + " JFR events (queue full)");
        }
    }

    private static void enqueueCopy(
            jdk.jfr.consumer.RecordedEvent e,
            boolean cpu,
            ConcurrentLinkedQueue<PendingJfrEvent> pool,
            ArrayBlockingQueue<PendingJfrEvent> pending,
            AtomicLong dropped) {
        PendingJfrEvent p = pool.poll();
        if (p == null) {
            p = new PendingJfrEvent();
        }
        try {
            if (cpu) {
                JfrEventBridge.copyCpuLoad(e, p);
            } else {
                JfrEventBridge.copyGcHeapSummary(e, p);
            }
            if (!pending.offer(p)) {
                dropped.incrementAndGet();
                p.clear();
                pool.offer(p);
            }
        } catch (RuntimeException ex) {
            p.clear();
            pool.offer(p);
        }
    }

    private static Properties producerProps(String bootstrap) {
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        p.put(ProducerConfig.ACKS_CONFIG, "1");
        p.put(ProducerConfig.LINGER_MS_CONFIG, 20);
        p.put(ProducerConfig.BATCH_SIZE_CONFIG, 64 * 1024);
        p.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "none");
        p.put(ProducerConfig.BUFFER_MEMORY_CONFIG, 32L * 1024 * 1024);
        p.put(ProducerConfig.CLIENT_ID_CONFIG, "jfr-telemetry-agent");
        return p;
    }

    private static String getenv(String k, String d) {
        String v = System.getenv(k);
        return v == null || v.isBlank() ? d : v;
    }

    private static int parseIntEnv(String k, int d) {
        String v = System.getenv(k);
        if (v == null || v.isBlank()) {
            return d;
        }
        try {
            return Integer.parseInt(v.trim());
        } catch (NumberFormatException e) {
            return d;
        }
    }

    private static List<String> splitUrls(String csv) {
        String[] parts = csv.split(",");
        List<String> out = new ArrayList<>(parts.length);
        for (String part : parts) {
            String t = part.trim();
            if (!t.isEmpty()) {
                out.add(t);
            }
        }
        if (out.isEmpty()) {
            out.add("http://localhost:8081");
        }
        return out;
    }
}
