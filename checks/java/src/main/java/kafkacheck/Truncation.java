package kafkacheck;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.LogTruncationException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;

/**
 * Reads partition 0 of a topic with two consumers, and waits until its log is cut. The first one has
 * no policy for a place that is lost, so it says where the log was cut. The second one goes on.
 */
final class Truncation {

    private static final Duration LIMIT = Duration.ofMinutes(3);

    /** Arguments: the brokers, the topic, how many records it has before the log is cut. */
    static void watch(String[] arguments) {
        TopicPartition partition = new TopicPartition(arguments[1], 0);
        int count = Integer.parseInt(arguments[2]);
        try (var strict = consumer(arguments[0], "none", partition);
                var lenient = consumer(arguments[0], "earliest", partition)) {
            readAll(strict, partition, count);
            readAll(lenient, partition, count);
            System.out.println("read " + strict.position(partition));
            System.out.println("cut " + cutOf(strict, partition));
            ConsumerRecord<String, String> next = nextOf(lenient);
            System.out.println("next " + next.offset() + " " + next.value());
        }
    }

    private static KafkaConsumer<String, String> consumer(String brokers, String policy, TopicPartition partition) {
        Map<String, Object> settings = Map.of("bootstrap.servers", brokers, "auto.offset.reset", policy);
        var consumer = new KafkaConsumer<>(settings, new StringDeserializer(), new StringDeserializer());
        consumer.assign(List.of(partition));
        consumer.seekToBeginning(List.of(partition));
        return consumer;
    }

    private static void readAll(KafkaConsumer<String, String> consumer, TopicPartition partition, int count) {
        long end = System.nanoTime() + LIMIT.toNanos();
        while (consumer.position(partition) < count) {
            consumer.poll(Duration.ofMillis(100));
            check(end);
        }
    }

    private static long cutOf(KafkaConsumer<String, String> consumer, TopicPartition partition) {
        long end = System.nanoTime() + LIMIT.toNanos();
        while (true) {
            try {
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(100))) {
                    throw new IllegalStateException("It read on at " + record.offset());
                }
            } catch (LogTruncationException exception) {
                return exception.divergentOffsets().get(partition).offset();
            }
            check(end);
        }
    }

    private static ConsumerRecord<String, String> nextOf(KafkaConsumer<String, String> consumer) {
        long end = System.nanoTime() + LIMIT.toNanos();
        while (true) {
            for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(100))) {
                return record;
            }
            check(end);
        }
    }

    private static void check(long end) {
        if (System.nanoTime() > end) {
            throw new IllegalStateException("It takes too long");
        }
    }
}
