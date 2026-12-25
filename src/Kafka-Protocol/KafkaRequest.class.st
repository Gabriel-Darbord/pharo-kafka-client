"
I am the superclass of the requests. Each has a number, and a class for its answer.

```
KafkaMetadataRequest apiKey. ""=> 3""
KafkaMetadataRequest responseClass ""=> KafkaMetadataResponse""
```
"
Class {
	#name : 'KafkaRequest',
	#superclass : 'KafkaMessage',
	#category : 'Kafka-Protocol-Bytes',
	#package : 'Kafka-Protocol',
	#tag : 'Bytes'
}

{ #category : 'accessing' }
KafkaRequest class >> apiKey [
	"The number of the request in the protocol."

	^ self subclassResponsibility
]

{ #category : 'accessing' }
KafkaRequest class >> responseClass [
	"What the broker answers."

	^ self subclassResponsibility
]

{ #category : 'accessing' }
KafkaRequest class >> withApiKey: anInteger ifNone: aBlock [

	^ self subclasses detect: [ :each | each apiKey = anInteger ] ifNone: aBlock
]
