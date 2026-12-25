package kafkacheck;

import java.lang.management.ManagementFactory;
import java.lang.management.MemoryPoolMXBean;
import java.lang.management.MemoryType;
import java.time.Duration;
import java.util.Properties;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;

/**
 * Writes records of 100 bytes and reads them again, with the settings that the Java client has by
 * itself. Three rounds, because the virtual machine is slow until it has compiled the code. The
 * package Kafka-Checks has the same for Pharo, in KafkaSpeedCheck.
 */
final class Speed {

    /** Arguments: the brokers, how the names of the new topics begin, how many records. */
    static void run(String[] arguments) {
        String brokers = arguments[0];
        String topic = arguments[1];
        int count = Integer.parseInt(arguments[2]);
        for (int round = 1; round <= 3; round++) {
            String name = topic + "-" + round;
            long start = System.nanoTime();
            write(brokers, name, count);
            long written = System.nanoTime();
            int read = read(brokers, name, count);
            long end = System.nanoTime();
            System.out.printf("round %d: written in %d ms, %d read in %d ms%n",
                    round, (written - start) / 1_000_000, read, (end - written) / 1_000_000);
        }
        long peak = 0;
        for (MemoryPoolMXBean pool : ManagementFactory.getMemoryPoolMXBeans()) {
            if (pool.getType() == MemoryType.HEAP) {
                peak += pool.getPeakUsage().getUsed();
            }
        }
        System.out.printf("largest heap: %d MB%n", peak / 1_000_000);
    }

    private static void write(String brokers, String topic, int count) {
        Properties settings = new Properties();
        settings.put("bootstrap.servers", brokers);
        byte[] value = new byte[100];
        try (var producer = new KafkaProducer<>(settings, new ByteArraySerializer(), new ByteArraySerializer())) {
            for (int index = 0; index < count; index++) {
                producer.send(new ProducerRecord<>(topic, value));
            }
        }
    }

    private static int read(String brokers, String topic, int count) {
        Properties settings = new Properties();
        settings.put("bootstrap.servers", brokers);
        settings.put("auto.offset.reset", "earliest");
        settings.put("enable.auto.commit", "false");
        int read = 0;
        try (var consumer = new KafkaConsumer<>(settings, new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
            consumer.assign(consumer.partitionsFor(topic).stream()
                    .map(each -> new TopicPartition(topic, each.partition())).toList());
            while (read < count) {
                read += consumer.poll(Duration.ofSeconds(10)).count();
            }
        }
        return read;
    }
}
