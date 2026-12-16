package lab;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.Metric;
import org.apache.kafka.common.MetricName;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicInteger;

public final class OrdersProducer {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final List<String> METRICS = List.of(
        "record-send-rate", "record-retry-total", "record-error-total",
        "request-latency-avg", "batch-size-avg", "records-per-request-avg",
        "buffer-available-bytes");

    private record Profile(String name, int lingerMs, int batchSize, String compression, int inFlight) {}

    private static Profile profile(String name) {
        return switch (name) {
            case "reliable" -> new Profile(name, 0, 16384, "none", 1);
            case "throughput" -> new Profile(name, 50, 262144, "lz4", 5);
            case "balanced" -> new Profile(name, 10, 65536, "lz4", 5);
            default -> throw new IllegalArgumentException("Profile must be reliable, throughput or balanced");
        };
    }

    private static Properties config(Profile profile, String bootstrap) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 120000);
        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 30000);
        props.put(ProducerConfig.LINGER_MS_CONFIG, profile.lingerMs());
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, profile.batchSize());
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, profile.compression());
        props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, profile.inFlight());
        return props;
    }

    private static void createTopic(String bootstrap, String topic) throws Exception {
        Properties props = new Properties();
        props.put("bootstrap.servers", bootstrap);
        try (Admin admin = Admin.create(props)) {
            try {
                admin.createTopics(List.of(new NewTopic(topic, 6, (short) 1))).all().get();
            } catch (ExecutionException e) {
                if (!(e.getCause() instanceof TopicExistsException)) throw e;
            }
            int partitions = admin.describeTopics(List.of(topic)).allTopicNames().get().get(topic).partitions().size();
            if (partitions != 6) throw new IllegalStateException("Topic must have exactly 6 partitions, got " + partitions);
        }
    }

    private static double percentile(List<Long> sorted, double p) {
        return sorted.get((int) Math.ceil(p * sorted.size()) - 1) / 1_000_000.0;
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 1 || args.length > 4) {
            throw new IllegalArgumentException("Usage: java -jar ... <reliable|throughput|balanced|verify> [count] [topic] [bootstrap]");
        }
        String mode = args[0];
        int count = args.length >= 2 ? Integer.parseInt(args[1]) : 10000;
        if (count < 1 || count > 1_000_000) throw new IllegalArgumentException("count must be 1..1000000");
        String topic = args.length >= 3 ? args[2] : "orders-demo";
        String bootstrap = args.length >= 4 ? args[3] : "localhost:9092";
        createTopic(bootstrap, topic);
        boolean verify = mode.equals("verify");
        Profile selected = profile(verify ? "balanced" : mode);
        if (verify) count = Math.max(count, 1000);
        Properties config = config(selected, bootstrap);
        var latency = new ConcurrentLinkedQueue<Long>();
        var failures = new ConcurrentLinkedQueue<String>();
        var observations = new ConcurrentLinkedQueue<String>();
        AtomicInteger delivered = new AtomicInteger();
        long start = System.nanoTime();
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(config)) {
            for (int i = 0; i < count; i++) {
                boolean unkeyed = verify && i >= count / 2;
                String key = unkeyed ? null : verify ? "order-42" : "order-" + (i % 100);
                Map<String, Object> event = new LinkedHashMap<>();
                event.put("order_id", key);
                event.put("payload", Map.of("sequence", i, "amount", 100 + i % 200));
                event.put("created_at", Instant.now().toString());
                String value = JSON.writeValueAsString(event);
                final int sequence = i;
                long sent = System.nanoTime();
                try {
                    producer.send(new ProducerRecord<>(topic, key, value), (metadata, error) -> {
                        if (error != null) {
                            failures.add(error.toString());
                        } else {
                            latency.add(System.nanoTime() - sent);
                            delivered.incrementAndGet();
                            if (verify) observations.add((unkeyed ? "null" : "order-42") +
                                " seq=" + sequence + " partition=" + metadata.partition() +
                                " offset=" + metadata.offset());
                        }
                    });
                } catch (RuntimeException error) {
                    failures.add(error.toString());
                }
            }
            producer.flush();
            double seconds = (System.nanoTime() - start) / 1_000_000_000.0;
            List<Long> sorted = new ArrayList<>(latency);
            sorted.sort(Long::compareTo);
            System.out.printf("profile=%s topic=%s count=%d delivered=%d failed=%d seconds=%.3f rate=%.2f events/s%n",
                    mode, topic, count, delivered.get(), failures.size(), seconds, delivered.get() / seconds);
            if (!sorted.isEmpty()) System.out.printf("ack_latency_ms p50=%.3f p95=%.3f%n", percentile(sorted, .50), percentile(sorted, .95));
            for (String wanted : METRICS) {
                producer.metrics().entrySet().stream()
                    .filter(e -> e.getKey().name().equals(wanted) && e.getKey().group().equals("producer-metrics"))
                    .findFirst().ifPresent(e -> System.out.println("metric " + wanted + "=" + e.getValue().metricValue()));
            }
            if (verify) {
                System.out.println("keyed partitions: " + observations.stream().filter(s -> s.startsWith("order-42 ")).map(s -> s.replaceAll(".*partition=(\\d+).*", "$1")).distinct().sorted().toList());
                System.out.println("null-key partitions: " + observations.stream().filter(s -> s.startsWith("null ")).map(s -> s.replaceAll(".*partition=(\\d+).*", "$1")).distinct().sorted().toList());
                observations.stream().filter(s -> s.startsWith("order-42 ")).limit(5).forEach(System.out::println);
                observations.stream().filter(s -> s.startsWith("null ")).limit(5).forEach(System.out::println);
            }
            if (!failures.isEmpty()) {
                failures.stream().limit(5).forEach(System.err::println);
                throw new IllegalStateException("Delivery errors: " + failures.size());
            }
        }
    }
}

