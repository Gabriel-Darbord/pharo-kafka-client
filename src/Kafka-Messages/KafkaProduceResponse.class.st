"
I am the message ProduceResponse of Apache Kafka, in the versions 3-13.

```
bytes := KafkaProduceResponse new bytesInVersion: 13.
KafkaProduceResponse fromBytes: bytes version: 13
```

KafkaCodeGenerator wrote me from protocol/messages/ProduceResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaProduceResponse',
	#superclass : 'KafkaResponse',
	#instVars : [
		'responses',
		'throttleTimeMs',
		'nodeEndpoints'
	],
	#category : 'Kafka-Messages-Produce',
	#package : 'Kafka-Messages',
	#tag : 'Produce'
}

{ #category : 'versions' }
KafkaProduceResponse class >> newestVersion [

	^ 13
]

{ #category : 'versions' }
KafkaProduceResponse class >> oldestFlexibleVersion [

	^ 9
]

{ #category : 'versions' }
KafkaProduceResponse class >> oldestVersion [

	^ 3
]

{ #category : 'initialization' }
KafkaProduceResponse >> initialize [

	super initialize.
	responses := #(  ).
	throttleTimeMs := 0.
	nodeEndpoints := #(  )
]

{ #category : 'accessing' }
KafkaProduceResponse >> nodeEndpoints [
	"Endpoints for all current-leaders enumerated in PartitionProduceResponses, with errors NOT_LEADER_OR_FOLLOWER."

	^ nodeEndpoints
]

{ #category : 'accessing' }
KafkaProduceResponse >> nodeEndpoints: anObject [

	nodeEndpoints := anObject
]

{ #category : 'reading' }
KafkaProduceResponse >> readFrom: aReader version: version [

	responses := aReader arrayOf: [ KafkaProduceResponseTopicProduce readFrom: aReader version: version ].
	throttleTimeMs := aReader int32.
	self readTagsFrom: aReader version: version
]

{ #category : 'reading' }
KafkaProduceResponse >> readTag: tag from: aReader version: version [

	(tag = 0 and: [ version >= 10 ]) ifTrue: [
		nodeEndpoints := aReader arrayOf: [ KafkaProduceResponseNodeEndpoint readFrom: aReader version: version ].
		^ true ].
	^ false
]

{ #category : 'accessing' }
KafkaProduceResponse >> responses [
	"Each produce response."

	^ responses
]

{ #category : 'accessing' }
KafkaProduceResponse >> responses: anObject [

	responses := anObject
]

{ #category : 'accessing' }
KafkaProduceResponse >> throttleTimeMs [
	"The duration in milliseconds for which the request was throttled due to a quota violation, or zero if the request did not violate any quota."

	^ throttleTimeMs
]

{ #category : 'accessing' }
KafkaProduceResponse >> throttleTimeMs: anObject [

	throttleTimeMs := anObject
]

{ #category : 'writing' }
KafkaProduceResponse >> writeOn: aWriter version: version [

	aWriter array: responses do: [ :each | each writeOn: aWriter version: version ].
	aWriter int32: throttleTimeMs.
	self writeTagsOn: aWriter version: version
]

{ #category : 'writing' }
KafkaProduceResponse >> writeTagsInto: fields version: version [

	version >= 10
		ifTrue: [ nodeEndpoints isEmpty ifFalse: [ self tag: 0 into: fields with: [ :writer | writer array: nodeEndpoints do: [ :each | each writeOn: writer version: version ] ] ] ]
		ifFalse: [ nodeEndpoints isEmpty ifFalse: [ self refuse: 'nodeEndpoints' version: version ] ]
]
