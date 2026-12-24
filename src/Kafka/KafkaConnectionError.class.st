"
I am signaled when a broker cannot be reached, or when it went away before it answered. Nobody knows then whether it did what the request asked.

```
[ (KafkaCluster on: 'localhost:1') metadata ] on: KafkaConnectionError do: [ :error | error messageText ]
```
"
Class {
	#name : 'KafkaConnectionError',
	#superclass : 'KafkaError',
	#category : 'Kafka-Errors',
	#package : 'Kafka',
	#tag : 'Errors'
}

{ #category : 'testing' }
KafkaConnectionError >> isMetadataStale [
	"The partitions of a broker that is gone get another leader."

	^ true
]

{ #category : 'testing' }
KafkaConnectionError >> isRetriable [

	^ true
]
