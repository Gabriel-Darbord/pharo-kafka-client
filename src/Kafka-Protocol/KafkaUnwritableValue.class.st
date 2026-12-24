"
I say that a value has no place in a message: a number is too large for its field, or the version of the message does not have the field.

```
KafkaWriter new int8: 200 ""signals me""
```
"
Class {
	#name : 'KafkaUnwritableValue',
	#superclass : 'KafkaError',
	#category : 'Kafka-Protocol-Errors',
	#package : 'Kafka-Protocol',
	#tag : 'Errors'
}
