"
I am the superclass of the answers of a broker.

```
bytes := KafkaMetadataResponse new bytesInVersion: 12.
KafkaMetadataResponse fromBytes: bytes version: 12
```
"
Class {
	#name : 'KafkaResponse',
	#superclass : 'KafkaMessage',
	#category : 'Kafka-Protocol-Bytes',
	#package : 'Kafka-Protocol',
	#tag : 'Bytes'
}
