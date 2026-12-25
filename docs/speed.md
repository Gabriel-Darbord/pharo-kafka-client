# Speed and memory

One million records of 100 bytes, without keys and without compression, to a topic with one
partition, and then read again. The broker runs in a container on the same computer. Each
number is the middle one of three rounds in the same program, with a new topic for each.

| | Write | Read | Memory |
| --- | --- | --- | --- |
| Pharo 14 | 2.8 s | 1.0 s | 137 MB before, at most 84 MB more |
| Java client 4.4.0, at most 128 MB of heap | 0.7 s | 0.6 s | 338 MB for the process |
| Java client 4.4.0, no limit | 1.0 s | 0.7 s | 1675 MB for the process |

The numbers are from an Apple M-series computer in December 2026, with the default settings of
both clients. Look at the relation between them, and measure on your own computer.

- **Pharo writes three to four times slower, and reads about one and a half times slower**, than
  Java. This is still about 350,000 records in a second when it writes, and a million when it
  reads.
- **The memory does not grow with the number of records.** A producer holds at most
  `bufferSize:` of records that wait. A consumer holds the answers that it has asked for,
  which `maximumBytes:` limits.
- Pharo's memory is that of the whole image, with its tools and with all the packages of the
  tests.
- The first round of Java is slower than the next ones, because the virtual machine still
  compiles. The middle one of three hides that.

A record that is made with a key and headers costs more. What the program does with a record is
often slower than all of this.

## Measure it

In Pharo, with the group `Tests` of the baseline:

```
(KafkaSpeedCheck on: 'localhost:9092' count: 1000000) run
```

In Java, after `mvn package` in `checks/java`. The three topics `speed-1` to `speed-3`, with one
partition each, have to be there:

```sh
java -Xmx128m -cp "checks/java/target/kafkacheck.jar:checks/java/target/lib/*" \
  kafkacheck.Main speed localhost:9092 speed 1000000
```
