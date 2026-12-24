package kafkacheck;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.kafka.common.compress.Compression;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.record.internal.CompressionType;
import org.apache.kafka.common.record.internal.MemoryRecords;
import org.apache.kafka.common.record.internal.MemoryRecordsBuilder;
import org.apache.kafka.common.record.internal.MutableRecordBatch;
import org.apache.kafka.common.record.internal.Record;
import org.apache.kafka.common.record.internal.RecordBatch;

import java.io.BufferedReader;
import java.io.PrintWriter;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Base64;
import java.util.Iterator;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;

/**
 * Exchanges random batches of records with the Pharo side, in files with one JSON object on each
 * line: the compression, the numbers of the producer, the records, and the bytes of the batch.
 */
final class Records {

    private static final ObjectMapper JSON = new ObjectMapper();

    /** Arguments: the file to write, how many batches for each compression, the seed, the compressions. */
    static void make(String[] arguments) throws Exception {
        int count = Integer.parseInt(arguments[1]);
        Random random = new Random(Long.parseLong(arguments[2]));
        try (PrintWriter out = new PrintWriter(Files.newBufferedWriter(Path.of(arguments[0])))) {
            for (String codec : Arrays.copyOfRange(arguments, 3, arguments.length)) {
                for (int index = 0; index < count; index++) {
                    ObjectNode line = randomLine(codec, random);
                    line.put("bytes", bytesOf(line));
                    out.println(line);
                }
            }
        }
    }

    private static ObjectNode randomLine(String codec, Random random) {
        ObjectNode line = JSON.createObjectNode();
        line.put("codec", codec);
        line.put("baseOffset", random.nextLong() >>> 2);
        line.put("leaderEpoch", random.nextInt(1000));
        boolean idempotent = random.nextBoolean();
        line.put("producerId", idempotent ? random.nextLong() >>> 1 : -1);
        line.put("producerEpoch", idempotent ? random.nextInt(32768) : -1);
        line.put("baseSequence", idempotent ? random.nextInt(1 << 30) : -1);
        line.put("transactional", idempotent && random.nextBoolean());
        ArrayNode records = line.putArray("records");
        long time = random.nextLong() >>> (1 + random.nextInt(40));
        for (int index = 0; index < 1 + random.nextInt(random.nextInt(10) == 0 ? 300 : 6); index++) {
            ObjectNode record = records.addObject();
            record.put("timestamp", Math.max(0, time + random.nextInt(2000) - 500));
            record.put("key", randomBytes(random));
            record.put("value", randomBytes(random));
            ArrayNode headers = record.putArray("headers");
            for (int each = random.nextInt(8) - 5; each > 0; each--) {
                headers.addArray().add("naïve " + random.nextInt(100)).add(randomBytes(random));
            }
        }
        return line;
    }

    private static byte[] randomBytes(Random random) {
        int kind = random.nextInt(20);
        if (kind == 0) {
            return null;
        }
        byte[] bytes = new byte[kind == 1 ? random.nextInt(20000) : random.nextInt(100)];
        if (kind < 10) {
            random.nextBytes(bytes);
        } else {
            Arrays.fill(bytes, (byte) random.nextInt());
        }
        return bytes;
    }

    private static String bytesOf(JsonNode line) throws Exception {
        MemoryRecordsBuilder builder = MemoryRecords.builder(
            ByteBuffer.allocate(1024),
            RecordBatch.MAGIC_VALUE_V2,
            Compression.of(CompressionType.forName(line.get("codec").asText())).build(),
            TimestampType.CREATE_TIME,
            line.get("baseOffset").asLong(),
            RecordBatch.NO_TIMESTAMP,
            line.get("producerId").asLong(),
            line.get("producerEpoch").shortValue(),
            line.get("baseSequence").asInt(),
            line.get("transactional").asBoolean(),
            line.get("leaderEpoch").asInt());
        for (JsonNode record : line.get("records")) {
            builder.append(record.get("timestamp").asLong(), record.get("key").binaryValue(),
                record.get("value").binaryValue(), headersOf(record));
        }
        ByteBuffer buffer = builder.build().buffer();
        byte[] bytes = new byte[buffer.remaining()];
        buffer.get(bytes);
        return Base64.getEncoder().encodeToString(bytes);
    }

    private static Header[] headersOf(JsonNode record) throws Exception {
        Header[] headers = new Header[record.get("headers").size()];
        for (int index = 0; index < headers.length; index++) {
            JsonNode header = record.get("headers").get(index);
            headers[index] = new RecordHeader(header.get(0).asText(), header.get(1).binaryValue());
        }
        return headers;
    }

    /** Argument: the file of the Pharo side. Fails when one line is wrong. */
    static void check(String[] arguments) throws Exception {
        Map<String, Integer> wrong = new TreeMap<>();
        int lines = 0;
        try (BufferedReader in = Files.newBufferedReader(Path.of(arguments[0]))) {
            for (String text = in.readLine(); text != null; text = in.readLine()) {
                lines++;
                JsonNode line = JSON.readTree(text);
                String problem;
                try {
                    problem = problemOf(line);
                } catch (RuntimeException error) {
                    problem = "Java cannot read it, " + error;
                }
                if (problem != null) {
                    wrong.merge(line.get("codec").asText() + ": " + problem, 1, Integer::sum);
                }
            }
        }
        wrong.forEach((problem, count) -> System.out.println(problem + " (" + count + " times)"));
        System.out.println(lines + " batches of Pharo were read, " +
            wrong.values().stream().mapToInt(Integer::intValue).sum() + " are wrong");
        if (!wrong.isEmpty() || lines == 0) {
            System.exit(1);
        }
    }

    private static String problemOf(JsonNode line) throws Exception {
        MemoryRecords all = MemoryRecords.readableRecords(ByteBuffer.wrap(line.get("bytes").binaryValue()));
        Iterator<MutableRecordBatch> batches = all.batches().iterator();
        MutableRecordBatch batch = batches.next();
        batch.ensureValid();
        if (batches.hasNext()) {
            return "there is more than one batch";
        }
        if (batch.producerId() != line.get("producerId").asLong()
            || batch.producerEpoch() != line.get("producerEpoch").asInt()
            || batch.baseSequence() != line.get("baseSequence").asInt()
            || batch.isTransactional() != line.get("transactional").asBoolean()
            || !batch.compressionType().name.equals(line.get("codec").asText())) {
            return "Java reads another header";
        }
        int index = 0;
        for (Record record : batch) {
            JsonNode expected = line.get("records").get(index);
            if (record.offset() != index
                || record.timestamp() != expected.get("timestamp").asLong()
                || !Arrays.equals(bytes(record.key()), expected.get("key").binaryValue())
                || !Arrays.equals(bytes(record.value()), expected.get("value").binaryValue())
                || !Arrays.equals(record.headers(), headersOf(expected))) {
                return "Java reads another record";
            }
            index++;
        }
        if (index != line.get("records").size()) {
            return "Java reads another number of records";
        }
        boolean isPlain = line.get("codec").asText().equals("none");
        return !isPlain || bytesOf(line).equals(line.get("bytes").asText()) ? null : "Java writes other bytes";
    }

    private static byte[] bytes(ByteBuffer buffer) {
        if (buffer == null) {
            return null;
        }
        byte[] bytes = new byte[buffer.remaining()];
        buffer.duplicate().get(bytes);
        return bytes;
    }

    private Records() {
    }
}
