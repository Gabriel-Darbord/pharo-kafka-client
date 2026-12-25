package kafkacheck;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.kafka.clients.producer.internals.BuiltInPartitioner;

import java.io.PrintWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.Random;

/** Writes random keys and the partition that the Java producer chooses for them, one JSON object on each line. */
final class Partitions {

    private static final ObjectMapper JSON = new ObjectMapper();

    /** Arguments: the file to write, how many keys, the seed. */
    static void make(String[] arguments) throws Exception {
        int count = Integer.parseInt(arguments[1]);
        Random random = new Random(Long.parseLong(arguments[2]));
        try (PrintWriter out = new PrintWriter(Files.newBufferedWriter(Path.of(arguments[0])))) {
            for (int index = 0; index < count; index++) {
                byte[] key = new byte[random.nextInt(40)];
                random.nextBytes(key);
                int partitions = 1 + random.nextInt(200);
                ObjectNode line = JSON.createObjectNode();
                line.put("key", Base64.getEncoder().encodeToString(key));
                line.put("partitions", partitions);
                line.put("partition", BuiltInPartitioner.partitionForKey(key, partitions));
                out.println(line);
            }
        }
    }
}
