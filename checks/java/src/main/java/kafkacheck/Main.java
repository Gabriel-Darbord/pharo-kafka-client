package kafkacheck;

import java.util.Arrays;

/** Starts one of the programs. The first argument is its name. */
public final class Main {

    public static void main(String[] arguments) throws Exception {
        if (arguments.length == 0) {
            System.err.println("Which program? errors, messages-make, messages-check, records-make, records-check, partitions-make, speed or truncation");
            System.exit(2);
        }
        String[] rest = Arrays.copyOfRange(arguments, 1, arguments.length);
        switch (arguments[0]) {
            case "errors" -> ErrorTable.main(rest);
            case "messages-make" -> Messages.make(rest);
            case "messages-check" -> Messages.check(rest);
            case "records-make" -> Records.make(rest);
            case "records-check" -> Records.check(rest);
            case "partitions-make" -> Partitions.make(rest);
            case "speed" -> Speed.run(rest);
            case "truncation" -> Truncation.watch(rest);
            default -> throw new IllegalArgumentException("There is no program " + arguments[0]);
        }
    }
}
