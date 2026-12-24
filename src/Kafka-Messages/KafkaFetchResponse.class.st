"
I am the message FetchResponse of Apache Kafka, in the versions 4-18.

```
bytes := KafkaFetchResponse new bytesInVersion: 18.
KafkaFetchResponse fromBytes: bytes version: 18
```

KafkaCodeGenerator wrote me from protocol/messages/FetchResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaFetchResponse',
	#superclass : 'KafkaResponse',
	#instVars : [
		'throttleTimeMs',
		'errorCode',
		'sessionId',
		'responses',
		'nodeEndpoints'
	],
	#category : 'Kafka-Messages-Fetch',
	#package : 'Kafka-Messages',
	#tag : 'Fetch'
}

{ #category : 'versions' }
KafkaFetchResponse class >> newestVersion [

	^ 18
]

{ #category : 'versions' }
KafkaFetchResponse class >> oldestFlexibleVersion [

	^ 12
]

{ #category : 'versions' }
KafkaFetchResponse class >> oldestVersion [

	^ 4
]

{ #category : 'accessing' }
KafkaFetchResponse >> errorCode [
	"The top level response error code."

	^ errorCode
]

{ #category : 'accessing' }
KafkaFetchResponse >> errorCode: anObject [

	errorCode := anObject
]

{ #category : 'initialization' }
KafkaFetchResponse >> initialize [

	super initialize.
	throttleTimeMs := 0.
	errorCode := 0.
	sessionId := 0.
	responses := #(  ).
	nodeEndpoints := #(  )
]

{ #category : 'accessing' }
KafkaFetchResponse >> nodeEndpoints [
	"Endpoints for all current-leaders enumerated in PartitionData, with errors NOT_LEADER_OR_FOLLOWER & FENCED_LEADER_EPOCH."

	^ nodeEndpoints
]

{ #category : 'accessing' }
KafkaFetchResponse >> nodeEndpoints: anObject [

	nodeEndpoints := anObject
]

{ #category : 'reading' }
KafkaFetchResponse >> readFrom: aReader version: version [

	throttleTimeMs := aReader int32.
	version >= 7 ifTrue: [ errorCode := aReader int16 ].
	version >= 7 ifTrue: [ sessionId := aReader int32 ].
	responses := aReader arrayOf: [ KafkaFetchResponseFetchableTopic readFrom: aReader version: version ].
	self readTagsFrom: aReader version: version
]

{ #category : 'reading' }
KafkaFetchResponse >> readTag: tag from: aReader version: version [

	(tag = 0 and: [ version >= 16 ]) ifTrue: [
		nodeEndpoints := aReader arrayOf: [ KafkaFetchResponseNodeEndpoint readFrom: aReader version: version ].
		^ true ].
	^ false
]

{ #category : 'accessing' }
KafkaFetchResponse >> responses [
	"The response topics."

	^ responses
]

{ #category : 'accessing' }
KafkaFetchResponse >> responses: anObject [

	responses := anObject
]

{ #category : 'accessing' }
KafkaFetchResponse >> sessionId [
	"The fetch session ID, or 0 if this is not part of a fetch session."

	^ sessionId
]

{ #category : 'accessing' }
KafkaFetchResponse >> sessionId: anObject [

	sessionId := anObject
]

{ #category : 'accessing' }
KafkaFetchResponse >> throttleTimeMs [
	"The duration in milliseconds for which the request was throttled due to a quota violation, or zero if the request did not violate any quota."

	^ throttleTimeMs
]

{ #category : 'accessing' }
KafkaFetchResponse >> throttleTimeMs: anObject [

	throttleTimeMs := anObject
]

{ #category : 'writing' }
KafkaFetchResponse >> writeOn: aWriter version: version [

	aWriter int32: throttleTimeMs.
	version >= 7 ifTrue: [ aWriter int16: errorCode ].
	version >= 7
		ifTrue: [ aWriter int32: sessionId ]
		ifFalse: [ sessionId = 0 ifFalse: [ self refuse: 'sessionId' version: version ] ].
	aWriter array: responses do: [ :each | each writeOn: aWriter version: version ].
	self writeTagsOn: aWriter version: version
]

{ #category : 'writing' }
KafkaFetchResponse >> writeTagsInto: fields version: version [

	version >= 16
		ifTrue: [ nodeEndpoints isEmpty ifFalse: [ self tag: 0 into: fields with: [ :writer | writer array: nodeEndpoints do: [ :each | each writeOn: writer version: version ] ] ] ]
		ifFalse: [ nodeEndpoints isEmpty ifFalse: [ self refuse: 'nodeEndpoints' version: version ] ]
]
