package com.syncmaster.connector.destination.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.syncmaster.model.DataRecord;
import com.syncmaster.model.OperationType;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.*;

/**
 * Integration test for Kafka Destination Writer using Testcontainers
 */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class KafkaDestinationWriterTest {
    private static final Logger log = LoggerFactory.getLogger(KafkaDestinationWriterTest.class);

    private static KafkaContainer kafkaContainer;
    private static String bootstrapServers;
    private ObjectMapper objectMapper;

    @BeforeAll
    static void setupKafka() {
        kafkaContainer = new KafkaContainer(
            DockerImageName.parse("apache/kafka:latest")
        );
        kafkaContainer.start();
        bootstrapServers = kafkaContainer.getBootstrapServers();
        log.info("Kafka container started on {}", bootstrapServers);
    }

    @AfterAll
    static void teardownKafka() {
        if (kafkaContainer != null) {
            kafkaContainer.stop();
        }
    }

    @BeforeEach
    void setup() {
        objectMapper = new ObjectMapper();
    }

    @Test
    @Order(1)
    void testWriteSingleRecord() throws Exception {
        String topic = "test-topic-1";

        KafkaDestinationConfig config = KafkaDestinationConfig.builder()
            .bootstrapServers(bootstrapServers)
            .topic(topic)
            .syncSend(true)
            .build();

        DataRecord record = createTestRecord(1, "user1", "user1@example.com");

        try (KafkaDestinationWriter writer = new KafkaDestinationWriter(config)) {
            writer.write(record);
        }

        // Verify message was sent
        List<String> messages = consumeMessages(topic, 1);
        assertThat(messages).hasSize(1);

        log.info("Write single record test passed");
    }

    @Test
    @Order(2)
    void testWriteMultipleRecords() throws Exception {
        String topic = "test-topic-2";

        KafkaDestinationConfig config = KafkaDestinationConfig.builder()
            .bootstrapServers(bootstrapServers)
            .topic(topic)
            .syncSend(true)
            .build();

        List<DataRecord> records = createTestRecords(100);

        try (KafkaDestinationWriter writer = new KafkaDestinationWriter(config)) {
            writer.write(records);
        }

        List<String> messages = consumeMessages(topic, 100);
        assertThat(messages).hasSize(100);

        log.info("Write multiple records test passed");
    }

    @Test
    @Order(3)
    void testWithKeyField() throws Exception {
        String topic = "test-topic-3";

        KafkaDestinationConfig config = KafkaDestinationConfig.builder()
            .bootstrapServers(bootstrapServers)
            .topic(topic)
            .keyField("id")
            .syncSend(true)
            .build();

        List<DataRecord> records = createTestRecords(10);

        try (KafkaDestinationWriter writer = new KafkaDestinationWriter(config)) {
            writer.write(records);
        }

        List<String> messages = consumeMessages(topic, 10);
        assertThat(messages).hasSize(10);

        log.info("Key field test passed");
    }

    @Test
    @Order(4)
    void testExactlyOnceSemantics() throws Exception {
        String topic = "test-topic-4";

        KafkaDestinationConfig config = KafkaDestinationConfig.builder()
            .bootstrapServers(bootstrapServers)
            .topic(topic)
            .exactlyOnce(true)
            .transactionalId("test-txn-1")
            .build();

        List<DataRecord> records = createTestRecords(50);

        try (KafkaDestinationWriter writer = new KafkaDestinationWriter(config)) {
            writer.write(records);
        }

        // Messages should be available after transaction commit
        List<String> messages = consumeMessages(topic, 50);
        assertThat(messages).hasSize(50);

        log.info("Exactly-once semantics test passed");
    }

    @Test
    @Order(5)
    void testCompression() throws Exception {
        String topic = "test-topic-5";

        String[] compressionTypes = {"snappy", "gzip", "lz4"};

        for (String compression : compressionTypes) {
            KafkaDestinationConfig config = KafkaDestinationConfig.builder()
                .bootstrapServers(bootstrapServers)
                .topic(topic + "-" + compression)
                .compression(compression)
                .syncSend(true)
                .build();

            List<DataRecord> records = createTestRecords(10);

            try (KafkaDestinationWriter writer = new KafkaDestinationWriter(config)) {
                writer.write(records);
            }

            List<String> messages = consumeMessages(topic + "-" + compression, 10);
            assertThat(messages).hasSize(10);
        }

        log.info("Compression test passed for all types");
    }

    @Test
    @Order(6)
    void testHighThroughput() throws Exception {
        String topic = "test-topic-6";

        KafkaDestinationConfig config = KafkaDestinationConfig.builder()
            .bootstrapServers(bootstrapServers)
            .topic(topic)
            .batchSize(32768)
            .lingerMs(10)
            .compression("snappy")
            .build();

        int messageCount = 10_000;
        List<DataRecord> records = createTestRecords(messageCount);

        long startTime = System.currentTimeMillis();

        try (KafkaDestinationWriter writer = new KafkaDestinationWriter(config)) {
            writer.write(records);
            writer.flush();
        }

        long duration = System.currentTimeMillis() - startTime;
        long throughput = messageCount * 1000 / Math.max(duration, 1);

        assertThat(throughput).isGreaterThan(1000); // At least 1K messages/sec

        log.info("High throughput test passed: {} messages in {} ms ({} msg/sec)",
            messageCount, duration, throughput);
    }

    @Test
    @Order(7)
    void testAsyncSend() throws Exception {
        String topic = "test-topic-7";

        KafkaDestinationConfig config = KafkaDestinationConfig.builder()
            .bootstrapServers(bootstrapServers)
            .topic(topic)
            .syncSend(false)
            .build();

        List<DataRecord> records = createTestRecords(100);

        try (KafkaDestinationWriter writer = new KafkaDestinationWriter(config)) {
            writer.write(records);
            writer.flush();
        }

        // Give async sends time to complete
        Thread.sleep(1000);

        List<String> messages = consumeMessages(topic, 100);
        assertThat(messages).hasSize(100);

        log.info("Async send test passed");
    }

    // Helper methods

    private DataRecord createTestRecord(int id, String name, String email) {
        return DataRecord.builder()
            .id(String.valueOf(id))
            .source("test")
            .timestamp(Instant.now())
            .operation(OperationType.INSERT)
            .data(Map.of(
                "id", id,
                "name", name,
                "email", email,
                "age", 20 + (id % 50)
            ))
            .build();
    }

    private List<DataRecord> createTestRecords(int count) {
        return IntStream.range(1, count + 1)
            .mapToObj(i -> createTestRecord(i, "user" + i, "user" + i + "@example.com"))
            .toList();
    }

    private List<String> consumeMessages(String topic, int expectedCount) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "test-consumer-" + UUID.randomUUID());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");

        List<String> messages = new ArrayList<>();

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(Collections.singletonList(topic));

            long startTime = System.currentTimeMillis();
            while (messages.size() < expectedCount && System.currentTimeMillis() - startTime < 30000) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));
                records.forEach(record -> messages.add(record.value()));
            }
        }

        return messages;
    }
}
