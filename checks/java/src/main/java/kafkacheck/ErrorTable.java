package kafkacheck;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.kafka.common.errors.InvalidMetadataException;
import org.apache.kafka.common.errors.RetriableException;
import org.apache.kafka.common.protocol.Errors;

import java.util.Arrays;
import java.util.Comparator;

/** Prints the errors that a broker can answer, as protocol/errors.json holds them. */
final class ErrorTable {

    static void main(String[] arguments) throws Exception {
        ObjectMapper mapper = new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT);
        ArrayNode table = mapper.createArrayNode();
        Arrays.stream(Errors.values())
            .filter(error -> error != Errors.NONE)
            .sorted(Comparator.comparingInt(Errors::code))
            .forEach(error -> {
                ObjectNode row = table.addObject();
                row.put("code", error.code());
                row.put("name", error.name());
                row.put("message", error.message());
                row.put("retriable", error.exception() instanceof RetriableException);
                row.put("staleMetadata", error.exception() instanceof InvalidMetadataException);
            });
        System.out.println(mapper.writeValueAsString(table));
    }
}
