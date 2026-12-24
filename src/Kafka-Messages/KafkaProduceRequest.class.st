"
I am the message ProduceRequest of Apache Kafka, in the versions 3-13.

```
bytes := KafkaProduceRequest new bytesInVersion: 13.
KafkaProduceRequest fromBytes: bytes version: 13
```

KafkaCodeGenerator wrote me from protocol/messages/ProduceRequest.json. Do not change me by hand.
"
Class {
	#name : 'KafkaProduceRequest',
	#superclass : 'KafkaRequest',
	#instVars : [
		'transactionalId',
		'acks',
		'timeoutMs',
		'topicData'
	],
	#category : 'Kafka-Messages-Produce',
	#package : 'Kafka-Messages',
	#tag : 'Produce'
}

{ #category : 'accessing' }
KafkaProduceRequest class >> apiKey [

	^ 0
]

{ #category : 'versions' }
KafkaProduceRequest class >> newestVersion [

	^ 13
]

{ #category : 'versions' }
KafkaProduceRequest class >> oldestFlexibleVersion [

	^ 9
]

{ #category : 'versions' }
KafkaProduceRequest class >> oldestVersion [

	^ 3
]

{ #category : 'accessing' }
KafkaProduceRequest class >> responseClass [

	^ KafkaProduceResponse
]

{ #category : 'accessing' }
KafkaProduceRequest >> acks [
	"The number of acknowledgments the producer requires the leader to have received before considering a request complete. Allowed values: 0 for no acknowledgments, 1 for only the leader and -1 for the full ISR."

	^ acks
]

{ #category : 'accessing' }
KafkaProduceRequest >> acks: anObject [

	acks := anObject
]

{ #category : 'initialization' }
KafkaProduceRequest >> initialize [

	super initialize.
	acks := 0.
	timeoutMs := 0.
	topicData := #(  )
]

{ #category : 'reading' }
KafkaProduceRequest >> readFrom: aReader version: version [

	transactionalId := aReader nullableString.
	acks := aReader int16.
	timeoutMs := aReader int32.
	topicData := aReader arrayOf: [ KafkaProduceRequestTopicProduceData readFrom: aReader version: version ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaProduceRequest >> timeoutMs [
	"The timeout to await a response in milliseconds."

	^ timeoutMs
]

{ #category : 'accessing' }
KafkaProduceRequest >> timeoutMs: anObject [

	timeoutMs := anObject
]

{ #category : 'accessing' }
KafkaProduceRequest >> topicData [
	"Each topic to produce to."

	^ topicData
]

{ #category : 'accessing' }
KafkaProduceRequest >> topicData: anObject [

	topicData := anObject
]

{ #category : 'accessing' }
KafkaProduceRequest >> transactionalId [
	"The transactional ID, or null if the producer is not transactional."

	^ transactionalId
]

{ #category : 'accessing' }
KafkaProduceRequest >> transactionalId: anObject [

	transactionalId := anObject
]

{ #category : 'writing' }
KafkaProduceRequest >> writeOn: aWriter version: version [

	aWriter nullableString: transactionalId.
	aWriter int16: acks.
	aWriter int32: timeoutMs.
	aWriter array: topicData do: [ :each | each writeOn: aWriter version: version ].
	self writeTagsOn: aWriter version: version
]
