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
KafkaError >> isRetriable [
	"Whether the same thing can succeed a little later."

	^ false
]
