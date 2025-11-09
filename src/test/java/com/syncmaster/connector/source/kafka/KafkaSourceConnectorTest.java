package com.syncmaster.connector.source.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.syncmaster.model.DataRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

import java.util.*;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.*;

/**
 * Integration test for Kafka Source Connector using Testcontainers
 */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class KafkaSourceConnectorTest {
    private static final Logger log = LoggerFactory.getLogger(KafkaSourceConnectorTest.class);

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
    void testConsumeMessages() throws Exception {
        String topic = "test-topic-1";

        // Produce test messages
        produceMessages(topic, 100);

        // Consume messages
        KafkaSourceConfig config = KafkaSourceConfig.builder()
            .bootstrapServers(bootstrapServers)
            .groupId("test-group-1")
            .topics(topic)
            .autoCommit(true)
            .pollContinuously(false)
            .build();

        try (KafkaSourceConnector connector = new KafkaSourceConnector(config)) {
            List<DataRecord> records = connector.consume(100)
                .collect(Collectors.toList());

            assertThat(records).hasSize(100);
            assertThat(records.get(0).data()).containsKeys("id", "message");
            assertThat(records.get(0).metadata()).containsKeys("topic", "partition", "offset");

            log.info("Consume messages test passed with {} records", records.size());
        }
    }

    @Test
    @Order(2)
    void testMultipleTopics() throws Exception {
        String topic1 = "test-topic-2a";
        String topic2 = "test-topic-2b";

        // Produce to multiple topics
        produceMessages(topic1, 50);
        produceMessages(topic2, 50);

        // Consume from multiple topics
        KafkaSourceConfig config = KafkaSourceConfig.builder()
            .bootstrapServers(bootstrapServers)
            .groupId("test-group-2")
            .topics(topic1, topic2)
            .autoCommit(true)
            .pollContinuously(false)
            .build();

        try (KafkaSourceConnector connector = new KafkaSourceConnector(config)) {
            List<DataRecord> records = connector.consume(100)
                .collect(Collectors.toList());

            assertThat(records).hasSize(100);

            // Verify records from both topics
            Set<String> topics = records.stream()
                .map(r -> r.metadata().get("topic"))
                .collect(Collectors.toSet());

            assertThat(topics).containsExactlyInAnyOrder(topic1, topic2);

            log.info("Multiple topics test passed");
        }
    }

    @Test
    @Order(3)
    void testManualCommit() throws Exception {
        String topic = "test-topic-3";
        produceMessages(topic, 50);

        KafkaSourceConfig config = KafkaSourceConfig.builder()
            .bootstrapServers(bootstrapServers)
            .groupId("test-group-3")
            .topics(topic)
            .autoCommit(false)
            .commitSync(true)
            .pollContinuously(false)
            .build();

        try (KafkaSourceConnector connector = new KafkaSourceConnector(config)) {
            List<DataRecord> records = connector.consume(50)
                .collect(Collectors.toList());

            assertThat(records).hasSize(50);

            // Manually commit
            connector.commitSync();

            log.info("Manual commit test passed");
        }
    }

    @Test
    @Order(4)
    void testSeekToBeginning() throws Exception {
        String topic = "test-topic-4";
        produceMessages(topic, 100);

        KafkaSourceConfig config = KafkaSourceConfig.builder()
            .bootstrapServers(bootstrapServers)
            .groupId("test-group-4")
            .topics(topic)
            .pollContinuously(false)
            .build();

        try (KafkaSourceConnector connector = new KafkaSourceConnector(config)) {
            // First consume some messages
            List<DataRecord> firstBatch = connector.consume(50)
                .collect(Collectors.toList());
            assertThat(firstBatch).hasSize(50);

            // Seek to beginning
            connector.seekToBeginning(topic, 0);

            // Consume again from beginning
            List<DataRecord> secondBatch = connector.consume(50)
                .collect(Collectors.toList());
            assertThat(secondBatch).hasSize(50);

            log.info("Seek to beginning test passed");
        }
    }

    @Test
    @Order(5)
    void testPartitionInfo() throws Exception {
        String topic = "test-topic-5";
        produceMessages(topic, 10);

        KafkaSourceConfig config = KafkaSourceConfig.builder()
            .bootstrapServers(bootstrapServers)
            .groupId("test-group-5")
            .topics(topic)
            .build();

        try (KafkaSourceConnector connector = new KafkaSourceConnector(config)) {
            Map<String, Integer> partitionCounts = connector.getPartitionCounts();

            assertThat(partitionCounts).containsKey(topic);
            assertThat(partitionCounts.get(topic)).isGreaterThan(0);

            log.info("Partition info test passed: {} has {} partitions",
                topic, partitionCounts.get(topic));
        }
    }

    @Test
    @Order(6)
    void testHighThroughput() throws Exception {
        String topic = "test-topic-6";

        // Produce 10,000 messages
        int messageCount = 10_000;
        produceMessages(topic, messageCount);

        KafkaSourceConfig config = KafkaSourceConfig.builder()
            .bootstrapServers(bootstrapServers)
            .groupId("test-group-6")
            .topics(topic)
            .maxPollRecords(1000)
            .autoCommit(true)
            .pollContinuously(false)
            .build();

        try (KafkaSourceConnector connector = new KafkaSourceConnector(config)) {
            long startTime = System.currentTimeMillis();

            long count = connector.consume(messageCount)
                .count();

            long duration = System.currentTimeMillis() - startTime;
            long throughput = count * 1000 / Math.max(duration, 1);

            assertThat(count).isEqualTo(messageCount);
            assertThat(throughput).isGreaterThan(1000); // At least 1K messages/sec

            log.info("High throughput test passed: {} messages in {} ms ({} msg/sec)",
                count, duration, throughput);
        }
    }

    @Test
    @Order(7)
    void testJsonDeserialization() throws Exception {
        String topic = "test-topic-7";

        // Produce JSON messages
        Map<String, Object> testData = Map.of(
            "id", 1,
            "name", "Test User",
            "email", "test@example.com",
            "nested", Map.of("key", "value")
        );

        produceJsonMessage(topic, testData);

        KafkaSourceConfig config = KafkaSourceConfig.builder()
            .bootstrapServers(bootstrapServers)
            .groupId("test-group-7")
            .topics(topic)
            .pollContinuously(false)
            .build();

        try (KafkaSourceConnector connector = new KafkaSourceConnector(config)) {
            List<DataRecord> records = connector.consume(1)
                .collect(Collectors.toList());

            assertThat(records).hasSize(1);

            DataRecord record = records.get(0);
            assertThat(record.data()).containsKeys("id", "name", "email", "nested");
            assertThat(record.data().get("nested")).isInstanceOf(Map.class);

            log.info("JSON deserialization test passed");
        }
    }

    @Test
    @Order(8)
    void testOffsetManagement() throws Exception {
        String topic = "test-topic-8";
        produceMessages(topic, 100);

        KafkaSourceConfig config = KafkaSourceConfig.builder()
            .bootstrapServers(bootstrapServers)
            .groupId("test-group-8")
            .topics(topic)
            .autoCommit(true)
            .pollContinuously(false)
            .build();

        try (KafkaSourceConnector connector = new KafkaSourceConnector(config)) {
            // Consume some messages
            connector.consume(50).forEach(r -> {});

            // Give some time for auto-commit
            Thread.sleep(6000);

            // Check committed offset
            long committedOffset = connector.getCommittedOffset(topic, 0);
            assertThat(committedOffset).isGreaterThan(0);

            log.info("Offset management test passed, committed offset: {}", committedOffset);
        }
    }

    // Helper methods

    private void produceMessages(String topic, int count) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (int i = 1; i <= count; i++) {
                Map<String, Object> data = Map.of(
                    "id", i,
                    "message", "Message " + i,
                    "timestamp", System.currentTimeMillis()
                );

                try {
                    String json = objectMapper.writeValueAsString(data);
                    ProducerRecord<String, String> record =
                        new ProducerRecord<>(topic, "key-" + i, json);
                    producer.send(record).get();
                } catch (Exception e) {
                    log.error("Failed to produce message", e);
                }
            }
            producer.flush();
        }

        log.info("Produced {} messages to topic {}", count, topic);
    }

    private void produceJsonMessage(String topic, Map<String, Object> data) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            String json = objectMapper.writeValueAsString(data);
            ProducerRecord<String, String> record = new ProducerRecord<>(topic, json);
            producer.send(record).get();
            producer.flush();
        } catch (Exception e) {
            log.error("Failed to produce JSON message", e);
        }
    }
}
