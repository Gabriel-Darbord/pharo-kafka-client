# The other side of the checks

[How it is checked](../docs/checks.md) says what they prove.

- `broker/`: scripts that start one broker, or three, in the container image `apache/kafka`.
- `java/`: small programs around the official client of Apache Kafka. `mvn package` builds
  them, and `java -cp "target/kafkacheck.jar:target/lib/*" kafkacheck.Main` lists them.
- `python/`: writes and reads records with confluent-kafka, which is made on librdkafka.
  `requirements.txt` has the checksums of the package for Linux.
- `samples/`: a small part of what the Java programs wrote, for the tests without a broker.
