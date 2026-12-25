package kafkacheck;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.Message;
import org.apache.kafka.common.protocol.MessageUtil;
import org.apache.kafka.common.protocol.types.RawTaggedField;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.PrintWriter;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashMap;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;

/**
 * Exchanges random messages with the Pharo side, in files with one JSON object on each line:
 * the name of the message, its version, its value in the JSON form of Apache Kafka, the tagged
 * fields that nobody knows, and the bytes.
 */
final class Messages {

    private static final ObjectMapper JSON =
        JsonMapper.builder().enable(JsonParser.Feature.ALLOW_COMMENTS).build();

    /** Arguments: the file to write, how many values for each version, the seed, the names of the messages. */
    static void make(String[] arguments) throws Exception {
        int count = Integer.parseInt(arguments[1]);
        Random random = new Random(Long.parseLong(arguments[2]));
        try (PrintWriter out = new PrintWriter(Files.newBufferedWriter(Path.of(arguments[0])))) {
            for (String name : Arrays.copyOfRange(arguments, 3, arguments.length)) {
                Description description = new Description(name);
                for (int version = description.versions.first; version <= description.versions.last; version++) {
                    for (int index = 0; index < count; index++) {
                        out.println(randomLine(description, (short) version, random));
                    }
                }
            }
        }
    }

    private static ObjectNode randomLine(Description description, short version, Random random) throws Exception {
        ObjectNode line = JSON.createObjectNode();
        line.put("message", description.name);
        line.put("version", version);
        line.set("value", description.randomStruct(description.fields, version, random));
        ArrayNode unknown = line.putArray("unknown");
        if (description.flexible.includes(version) && random.nextInt(4) == 0) {
            for (int tag = 1000; tag < 1001 + random.nextInt(3); tag++) {
                unknown.addArray().add(tag).add(randomBytes(random));
            }
        }
        line.put("bytes", bytesOf(messageOf(line), version));
        return line;
    }

    /** Argument: the file of the Pharo side. Fails when one line is wrong. */
    static void check(String[] arguments) throws Exception {
        Map<String, Integer> wrong = new TreeMap<>();
        int lines = 0;
        try (BufferedReader in = Files.newBufferedReader(Path.of(arguments[0]))) {
            for (String text = in.readLine(); text != null; text = in.readLine()) {
                lines++;
                JsonNode line = JSON.readTree(text);
                String problem = problemOf(line);
                if (problem != null) {
                    String key = line.get("message").asText() + " version " + line.get("version") + ": " + problem;
                    if (wrong.merge(key, 1, Integer::sum) == 1) {
                        System.out.println(key + "\n  " + text);
                    }
                }
            }
        }
        System.out.println(lines + " messages of Pharo were read, " +
            wrong.values().stream().mapToInt(Integer::intValue).sum() + " are wrong");
        if (!wrong.isEmpty() || lines == 0) {
            System.exit(1);
        }
    }

    private static String problemOf(JsonNode line) throws Exception {
        short version = line.get("version").shortValue();
        Message expected = messageOf(line);
        ByteBuffer buffer = ByteBuffer.wrap(line.get("bytes").binaryValue());
        Message actual = (Message) dataClass(line.get("message").asText()).getDeclaredConstructor().newInstance();
        try {
            actual.read(new ByteBufferAccessor(buffer), version);
        } catch (RuntimeException error) {
            return "Java cannot read it, " + error;
        }
        if (buffer.hasRemaining()) {
            return "Java does not read all of the bytes";
        }
        if (!expected.equals(actual)) {
            return "Java reads another value";
        }
        return bytesOf(expected, version).equals(line.get("bytes").asText()) ? null : "Java writes other bytes";
    }

    private static Class<?> dataClass(String name) throws ClassNotFoundException {
        String full = "org.apache.kafka.common.message." + name;
        try {
            return Class.forName(full + "Data");
        } catch (ClassNotFoundException absent) {
            return Class.forName(full);
        }
    }

    private static Message messageOf(JsonNode line) throws Exception {
        Class<?> converter = Class.forName(dataClass(line.get("message").asText()).getName() + "JsonConverter");
        Method read = converter.getMethod("read", JsonNode.class, short.class);
        Message message;
        try {
            message = (Message) read.invoke(null, line.get("value"), line.get("version").shortValue());
        } catch (InvocationTargetException wrapped) {
            throw new IllegalStateException("Not a value of the message: " + line, wrapped.getCause());
        }
        for (JsonNode field : line.get("unknown")) {
            message.unknownTaggedFields().add(new RawTaggedField(field.get(0).asInt(), field.get(1).binaryValue()));
        }
        return message;
    }

    private static String bytesOf(Message message, short version) {
        ByteBuffer buffer = MessageUtil.toByteBufferAccessor(message, version).buffer();
        byte[] bytes = new byte[buffer.remaining()];
        buffer.get(bytes);
        return Base64.getEncoder().encodeToString(bytes);
    }

    private static byte[] randomBytes(Random random) {
        byte[] bytes = new byte[random.nextInt(20) == 0 ? 200 + random.nextInt(200) : random.nextInt(12)];
        random.nextBytes(bytes);
        return bytes;
    }

    private static String randomString(Random random) {
        int size = random.nextInt(20) == 0 ? 130 + random.nextInt(200) : random.nextInt(12);
        int[] points = new int[size];
        for (int index = 0; index < size; index++) {
            points[index] = switch (random.nextInt(8)) {
                case 0 -> 0xA0 + random.nextInt(0x500);
                case 1 -> 0x4E00 + random.nextInt(0x1000);
                case 2 -> 0x1F300 + random.nextInt(0x100);
                default -> 32 + random.nextInt(95);
            };
        }
        return new String(points, 0, size);
    }

    /** A whole number of so many bits. The ends of the range come often. */
    private static long randomNumber(int bits, boolean signed, Random random) {
        long low = signed ? -1L << (bits - 1) : 0;
        long high = signed ? ~low : (1L << bits) - 1;
        return switch (random.nextInt(8)) {
            case 0 -> low;
            case 1 -> high;
            case 2 -> 0;
            case 3 -> signed ? -1 : 1;
            case 4 -> random.nextInt(100);
            default -> signed ? random.nextLong() >> (64 - bits) : random.nextLong() >>> (64 - bits);
        };
    }

    private record Versions(int first, int last) {
        static Versions of(JsonNode node) {
            String text = node == null ? "none" : node.asText();
            if (text.equals("none")) {
                return new Versions(1, 0);
            }
            if (text.endsWith("+")) {
                return new Versions(Integer.parseInt(text.substring(0, text.length() - 1)), Integer.MAX_VALUE);
            }
            String[] ends = text.split("-");
            return new Versions(Integer.parseInt(ends[0]), Integer.parseInt(ends[ends.length - 1]));
        }

        boolean includes(int version) {
            return first <= version && version <= last;
        }
    }

    /** The description of one message, which kafka-clients carries. */
    private static final class Description {
        final String name;
        final Versions versions;
        final Versions flexible;
        final JsonNode fields;
        final Map<String, JsonNode> structs = new HashMap<>();

        Description(String name) throws IOException {
            this.name = name;
            try (InputStream in = Messages.class.getResourceAsStream("/common/message/" + name + ".json")) {
                JsonNode root = JSON.readTree(in);
                versions = Versions.of(root.get("validVersions"));
                flexible = Versions.of(root.get("flexibleVersions"));
                fields = root.get("fields");
                if (root.has("commonStructs")) {
                    root.get("commonStructs").forEach(each -> structs.put(each.get("name").asText(), each.get("fields")));
                }
            }
        }

        ObjectNode randomStruct(JsonNode someFields, short version, Random random) {
            ObjectNode value = JSON.createObjectNode();
            for (JsonNode field : someFields) {
                boolean isTagged = Versions.of(field.get("taggedVersions")).includes(version);
                if (Versions.of(field.get("versions")).includes(version) && !(isTagged && random.nextBoolean())) {
                    String fieldName = field.get("name").asText();
                    value.set(fieldName.substring(0, 1).toLowerCase() + fieldName.substring(1),
                        randomValue(field, version, random));
                }
            }
            return value;
        }

        JsonNode randomValue(JsonNode field, short version, Random random) {
            if (Versions.of(field.get("nullableVersions")).includes(version) && random.nextInt(4) == 0) {
                return JsonNodeFactory.instance.nullNode();
            }
            String type = field.get("type").asText();
            if (!type.startsWith("[]")) {
                return randomValue(type, field, version, random);
            }
            ArrayNode array = JSON.createArrayNode();
            for (int left = random.nextInt(4); left > 0; left--) {
                array.add(randomValue(type.substring(2), field, version, random));
            }
            return array;
        }

        JsonNode randomValue(String type, JsonNode field, short version, Random random) {
            JsonNodeFactory nodes = JsonNodeFactory.instance;
            return switch (type) {
                case "bool" -> nodes.booleanNode(random.nextBoolean());
                case "int8" -> nodes.numberNode((int) randomNumber(8, true, random));
                case "int16" -> nodes.numberNode((int) randomNumber(16, true, random));
                case "uint16" -> nodes.numberNode((int) randomNumber(16, false, random));
                case "int32" -> nodes.numberNode((int) randomNumber(32, true, random));
                case "uint32" -> nodes.numberNode(randomNumber(32, false, random));
                case "int64" -> nodes.numberNode(randomNumber(64, true, random));
                case "string" -> nodes.textNode(randomString(random));
                case "bytes", "records" -> nodes.binaryNode(randomBytes(random));
                case "uuid" -> nodes.textNode(
                    (random.nextInt(4) == 0 ? Uuid.ZERO_UUID : new Uuid(random.nextLong(), random.nextLong())).toString());
                default -> randomStruct(field.has("fields") ? field.get("fields") : structs.get(type), version, random);
            };
        }
    }
}
