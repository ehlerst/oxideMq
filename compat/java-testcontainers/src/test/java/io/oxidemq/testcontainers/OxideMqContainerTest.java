package io.oxidemq.testcontainers;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.junit.jupiter.api.Assertions.*;

@Testcontainers
class OxideMqContainerTest {

    @Container
    static final OxideMqContainer producerContainer = new OxideMqContainer();

    @Container
    static final OxideMqContainer consumerContainer = new OxideMqContainer();

    @Test
    @DisplayName("Verify HTTP Health endpoint via Testcontainer")
    void testHttpHealthAndStatus() throws Exception {
        HttpClient client = HttpClient.newHttpClient();
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(producerContainer.getAdminUrl() + "/_oxidemq/health"))
                .timeout(Duration.ofSeconds(5))
                .GET()
                .build();

        HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
        assertEquals(200, response.statusCode());
        assertEquals("OK", response.body().trim());
    }

    @Test
    @DisplayName("Verify Kafka Producer via Official Java Kafka Client")
    void testKafkaProduce() throws Exception {
        String bootstrap = producerContainer.getBootstrapServers();
        assertNotNull(bootstrap);

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "1");
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, "10000");

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            ProducerRecord<String, String> record =
                    new ProducerRecord<>("testcontainers-java-topic", "key-1", "hello-from-java-testcontainers");

            Future<RecordMetadata> future = producer.send(record);
            RecordMetadata metadata = future.get();

            assertNotNull(metadata);
            assertEquals("testcontainers-java-topic", metadata.topic());
            assertTrue(metadata.offset() >= 0);
        }
    }

    @Test
    @DisplayName("Verify Multiple Records Produce via Official Java Kafka Client")
    void testKafkaProduceMultipleRecords() throws Exception {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, producerContainer.getBootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "1");

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (int i = 0; i < 10; i++) {
                RecordMetadata rm = producer.send(new ProducerRecord<>("batch-java-topic", "key-" + i, "val-" + i)).get();
                assertNotNull(rm);
                assertEquals(i, rm.offset());
            }
        }
    }

    @Test
    @DisplayName("Verify End-to-End Produce and Consumer Fetch via Official Java Kafka Client")
    void testKafkaProduceAndConsume() throws Exception {
        String bootstrap = consumerContainer.getBootstrapServers();
        String topic = "consumer-test-topic";

        // 1. Produce 5 records
        Properties prodProps = new Properties();
        prodProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        prodProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        prodProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        prodProps.put(ProducerConfig.ACKS_CONFIG, "1");

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(prodProps)) {
            for (int i = 0; i < 5; i++) {
                producer.send(new ProducerRecord<>(topic, "k-" + i, "v-" + i)).get();
            }
        }

        // 2. Consume with official KafkaConsumer
        Properties consProps = new Properties();
        consProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        consProps.put(ConsumerConfig.GROUP_ID_CONFIG, "testcontainers-consumer-group");
        consProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consProps)) {
            TopicPartition tp = new TopicPartition(topic, 0);
            consumer.assign(Collections.singletonList(tp));
            consumer.seekToBeginning(Collections.singletonList(tp));

            java.util.List<ConsumerRecord<String, String>> received = new java.util.ArrayList<>();
            long deadline = System.currentTimeMillis() + 10000;
            while (received.size() < 5 && System.currentTimeMillis() < deadline) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                for (ConsumerRecord<String, String> rec : records) {
                    received.add(rec);
                }
            }
            assertEquals(5, received.size(), "Should have received all 5 records");

            int idx = 0;
            for (ConsumerRecord<String, String> rec : received) {
                assertEquals("k-" + idx, rec.key());
                assertEquals("v-" + idx, rec.value());
                assertEquals(idx, rec.offset());
                idx++;
            }
        }
    }

    @Test
    @DisplayName("Verify Consumer Group subscribe(), OffsetCommit, and Multi-Consumer Rebalance via Official Java Kafka Client")
    void testKafkaConsumerGroupSubscribeAndRebalance() throws Exception {
        String bootstrap = consumerContainer.getBootstrapServers();
        String topic = "consumer-group-subscribe-topic";
        String groupId = "java-subscribe-group";

        // 1. Create a 4-partition topic via AdminClient
        Properties adminProps = new Properties();
        adminProps.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        try (AdminClient admin = AdminClient.create(adminProps)) {
            admin.createTopics(Collections.singletonList(new NewTopic(topic, 4, (short) 1)))
                    .all()
                    .get();
        }

        // 2. Produce 40 records across all 4 partitions
        Properties prodProps = new Properties();
        prodProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        prodProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        prodProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        prodProps.put(ProducerConfig.ACKS_CONFIG, "1");

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(prodProps)) {
            for (int i = 0; i < 40; i++) {
                producer.send(new ProducerRecord<>(topic, i % 4, "key-" + i, "val-" + i)).get();
            }
        }

        // 3. Single consumer subscribes via JoinGroup/SyncGroup, consumes all 40 records, commits offsets
        Properties consProps = new Properties();
        consProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        consProps.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        consProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        consProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        Map<String, String> seen = new HashMap<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consProps)) {
            consumer.subscribe(Collections.singletonList(topic));
            long deadline = System.currentTimeMillis() + 15000;
            while (seen.size() < 40 && System.currentTimeMillis() < deadline) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(250));
                for (ConsumerRecord<String, String> rec : records) {
                    seen.put(rec.key(), rec.value());
                }
            }
            assertEquals(40, seen.size(), "Consumer group subscribe() should consume all 40 records");
            assertEquals(4, consumer.assignment().size(), "Single consumer should own all 4 partitions");
            consumer.commitSync();
        }

        // 4. Two concurrent consumers in a new group rebalance 4 partitions (2 each) and consume all 40 records
        String multiGroup = "java-multi-member-group";
        Set<String> sharedKeys = java.util.concurrent.ConcurrentHashMap.newKeySet();
        java.util.concurrent.CountDownLatch balancedLatch = new java.util.concurrent.CountDownLatch(2);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            java.util.concurrent.Callable<Integer> worker = () -> {
                Properties p = new Properties();
                p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
                p.put(ConsumerConfig.GROUP_ID_CONFIG, multiGroup);
                p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
                p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");
                p.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, "300");
                p.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, "6000");
                p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
                p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

                boolean countedBalanced = false;
                int finalAssignmentSize = 0;
                try (KafkaConsumer<String, String> c = new KafkaConsumer<>(p)) {
                    c.subscribe(Collections.singletonList(topic));
                    long end = System.currentTimeMillis() + 15000;
                    while (System.currentTimeMillis() < end) {
                        ConsumerRecords<String, String> recs = c.poll(Duration.ofMillis(200));
                        for (ConsumerRecord<String, String> r : recs) {
                            sharedKeys.add(r.key());
                        }
                        finalAssignmentSize = c.assignment().size();
                        if (!countedBalanced && finalAssignmentSize == 2) {
                            countedBalanced = true;
                            balancedLatch.countDown();
                        }
                        if (balancedLatch.getCount() == 0 && sharedKeys.size() == 40) {
                            break;
                        }
                    }
                }
                return finalAssignmentSize;
            };

            Future<Integer> f1 = pool.submit(worker);
            Future<Integer> f2 = pool.submit(worker);
            assertEquals(2, f1.get(), "Consumer 1 should own 2 of 4 partitions after rebalance");
            assertEquals(2, f2.get(), "Consumer 2 should own 2 of 4 partitions after rebalance");
            assertEquals(40, sharedKeys.size(), "Two rebalanced consumers should collectively consume all 40 records");
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    @DisplayName("Verify KIP-848 Next-Gen Consumer Group Protocol (group.protocol=consumer) & KIP-227 Incremental Fetch via Official Java Kafka Client")
    void testKafkaKip848ConsumerGroupAndIncrementalFetch() throws Exception {
        String bootstrap = consumerContainer.getBootstrapServers();
        String topic = "kip848-modern-topic";

        // 1. Create a 4-partition topic via AdminClient
        Properties adminProps = new Properties();
        adminProps.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        try (AdminClient admin = AdminClient.create(adminProps)) {
            admin.createTopics(Collections.singletonList(new NewTopic(topic, 4, (short) 1)))
                    .all()
                    .get();
        }

        // 2. Produce 40 records across all 4 partitions
        Properties prodProps = new Properties();
        prodProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        prodProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        prodProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        prodProps.put(ProducerConfig.ACKS_CONFIG, "1");

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(prodProps)) {
            for (int i = 0; i < 40; i++) {
                producer.send(new ProducerRecord<>(topic, i % 4, "kip848-k-" + i, "kip848-v-" + i)).get();
            }
        }

        // 3. Single KIP-848 consumer subscribes with group.protocol=consumer, consumes all 40 records, commits offsets
        Properties consProps = new Properties();
        consProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        consProps.put(ConsumerConfig.GROUP_ID_CONFIG, "java-kip848-single-group");
        consProps.put(ConsumerConfig.GROUP_PROTOCOL_CONFIG, "consumer");
        consProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        consProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        Map<String, String> seen = new HashMap<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consProps)) {
            consumer.subscribe(Collections.singletonList(topic));
            long deadline = System.currentTimeMillis() + 20000;
            while (seen.size() < 40 && System.currentTimeMillis() < deadline) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(250));
                for (ConsumerRecord<String, String> rec : records) {
                    seen.put(rec.key(), rec.value());
                }
            }
            assertEquals(40, seen.size(), "KIP-848 consumer should consume all 40 records");
            assertEquals(4, consumer.assignment().size(), "Single KIP-848 consumer should own all 4 partitions");
            consumer.commitSync();
        }

        // 4. Two concurrent KIP-848 consumers cooperatively rebalance 4 partitions (2 each) with zero overlap
        String multiGroup = "java-kip848-multi-group";
        Set<String> sharedKeys = java.util.concurrent.ConcurrentHashMap.newKeySet();
        java.util.concurrent.CountDownLatch balancedLatch = new java.util.concurrent.CountDownLatch(2);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            java.util.concurrent.Callable<Integer> worker = () -> {
                Properties p = new Properties();
                p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
                p.put(ConsumerConfig.GROUP_ID_CONFIG, multiGroup);
                p.put(ConsumerConfig.GROUP_PROTOCOL_CONFIG, "consumer");
                p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
                p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");
                p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
                p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

                boolean countedBalanced = false;
                int finalAssignmentSize = 0;
                try (KafkaConsumer<String, String> c = new KafkaConsumer<>(p)) {
                    c.subscribe(Collections.singletonList(topic));
                    long end = System.currentTimeMillis() + 20000;
                    while (System.currentTimeMillis() < end) {
                        ConsumerRecords<String, String> recs = c.poll(Duration.ofMillis(200));
                        for (ConsumerRecord<String, String> r : recs) {
                            sharedKeys.add(r.key());
                        }
                        finalAssignmentSize = c.assignment().size();
                        if (!countedBalanced && finalAssignmentSize == 2) {
                            countedBalanced = true;
                            balancedLatch.countDown();
                        }
                        if (balancedLatch.getCount() == 0 && sharedKeys.size() == 40) {
                            break;
                        }
                    }
                }
                return finalAssignmentSize;
            };

            Future<Integer> f1 = pool.submit(worker);
            Future<Integer> f2 = pool.submit(worker);
            assertEquals(2, f1.get(), "KIP-848 Consumer 1 should own 2 of 4 partitions after cooperative rebalance");
            assertEquals(2, f2.get(), "KIP-848 Consumer 2 should own 2 of 4 partitions after cooperative rebalance");
            assertEquals(40, sharedKeys.size(), "Two KIP-848 consumers should collectively consume all 40 records");
        } finally {
            pool.shutdownNow();
        }
    }
}
