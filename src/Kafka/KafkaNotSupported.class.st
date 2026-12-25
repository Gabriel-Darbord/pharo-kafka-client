"
I am signaled when the broker is too old for what is asked, or when a part of the client is not loaded, such as a compression.

```
[ KafkaCodec named: 'snappy' ] on: KafkaNotSupported do: [ :error | error messageText ]
```
"
Class {
	#name : 'KafkaNotSupported',
	#superclass : 'KafkaError',
	#category : 'Kafka-Errors',
	#package : 'Kafka',
	#tag : 'Errors'
}
