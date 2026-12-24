"
I am signaled when something was not done in its time. My text says what, and names the last error that was met on the way.

```
[ (producer send: 'hello' to: 'greetings') wait: 1 second ] on: KafkaTimeout do: [ :error | error messageText ]
```
"
Class {
	#name : 'KafkaTimeout',
	#superclass : 'KafkaError',
	#category : 'Kafka-Errors',
	#package : 'Kafka',
	#tag : 'Errors'
}

{ #category : 'testing' }
KafkaTimeout >> isMetadataStale [

	^ true
]

{ #category : 'testing' }
KafkaTimeout >> isRetriable [

	^ true
]
