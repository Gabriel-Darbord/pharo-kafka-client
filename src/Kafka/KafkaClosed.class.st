"
I am signaled when a client is used after it was closed. It was closed by #close, or because the image was saved.

```
producer close.
[ producer send: 'hello' to: 'greetings' ] on: KafkaClosed do: [ :error | error messageText ]
```
"
Class {
	#name : 'KafkaClosed',
	#superclass : 'KafkaError',
	#category : 'Kafka-Errors',
	#package : 'Kafka',
	#tag : 'Errors'
}
