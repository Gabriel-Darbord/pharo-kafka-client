"
I am the superclass of all the errors of the Kafka client. Handle me to handle them all.

```
[ producer send: 'hello' to: 'greetings' ]
	on: KafkaError
	do: [ :error | error isRetriable ]
```

#isRetriable says whether the same thing can succeed a little later. The client already tries again by itself, so when you see such an error, its time was over.
"
Class {
	#name : 'KafkaError',
	#superclass : 'Error',
	#category : 'Kafka-Protocol-Errors',
	#package : 'Kafka-Protocol',
	#tag : 'Errors'
}

{ #category : 'testing' }
KafkaError >> isMemberLost [

	^ false
]

{ #category : 'testing' }
KafkaError >> isMetadataStale [
	"Whether the client must first ask again where the partitions are."

	^ false
]

{ #category : 'testing' }
KafkaError >> isOffsetOutOfRange [
	"The broker has no record any more, or not yet, where a consumer wants to read."

	^ false
]

{ #category : 'testing' }
KafkaError >> isRetriable [
	"Whether the same thing can succeed later."

	^ false
]

{ #category : 'copying' }
KafkaError >> postCopy [
	"An error that came in one process is signaled in the processes that wait for it, in each as a copy."

	super postCopy.
	signaler := nil.
	signalContext := nil.
	handlerContext := nil.
	outerContext := nil
]
