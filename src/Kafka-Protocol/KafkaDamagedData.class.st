"
I say that bytes are not what the protocol of Kafka describes: they end too early, a length is impossible, or a checksum is wrong.

```
(KafkaReader on: #[ 0 1 ]) int32 ""signals me: 4 bytes are needed, and only 2 are left""
```
"
Class {
	#name : 'KafkaDamagedData',
	#superclass : 'KafkaError',
	#category : 'Kafka-Protocol-Errors',
	#package : 'Kafka-Protocol',
	#tag : 'Errors'
}
