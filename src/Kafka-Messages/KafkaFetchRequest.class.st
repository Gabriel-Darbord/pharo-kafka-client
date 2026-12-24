"
I am the message FetchRequest of Apache Kafka, in the versions 4-18.

```
bytes := KafkaFetchRequest new bytesInVersion: 18.
KafkaFetchRequest fromBytes: bytes version: 18
```

KafkaCodeGenerator wrote me from protocol/messages/FetchRequest.json. Do not change me by hand.
"
Class {
	#name : 'KafkaFetchRequest',
	#superclass : 'KafkaRequest',
	#instVars : [
		'clusterId',
		'replicaId',
		'replicaState',
		'maxWaitMs',
		'minBytes',
		'maxBytes',
		'isolationLevel',
		'sessionId',
		'sessionEpoch',
		'topics',
		'forgottenTopicsData',
		'rackId'
	],
	#category : 'Kafka-Messages-Fetch',
	#package : 'Kafka-Messages',
	#tag : 'Fetch'
}

{ #category : 'accessing' }
KafkaFetchRequest class >> apiKey [

	^ 1
]

{ #category : 'versions' }
KafkaFetchRequest class >> newestVersion [

	^ 18
]

{ #category : 'versions' }
KafkaFetchRequest class >> oldestFlexibleVersion [

	^ 12
]

{ #category : 'versions' }
KafkaFetchRequest class >> oldestVersion [

	^ 4
]

{ #category : 'accessing' }
KafkaFetchRequest class >> responseClass [

	^ KafkaFetchResponse
]

{ #category : 'accessing' }
KafkaFetchRequest >> clusterId [
	"The clusterId if known. This is used to validate metadata fetches prior to broker registration."

	^ clusterId
]

{ #category : 'accessing' }
KafkaFetchRequest >> clusterId: anObject [

	clusterId := anObject
]

{ #category : 'accessing' }
KafkaFetchRequest >> forgottenTopicsData [
	"In an incremental fetch request, the partitions to remove."

	^ forgottenTopicsData
]

{ #category : 'accessing' }
KafkaFetchRequest >> forgottenTopicsData: anObject [

	forgottenTopicsData := anObject
]

{ #category : 'initialization' }
KafkaFetchRequest >> initialize [

	super initialize.
	replicaId := -1.
	replicaState := KafkaFetchRequestReplicaState new.
	maxWaitMs := 0.
	minBytes := 0.
	maxBytes := 16r7FFFFFFF.
	isolationLevel := 0.
	sessionId := 0.
	sessionEpoch := -1.
	topics := #(  ).
	forgottenTopicsData := #(  ).
	rackId := ''
]

{ #category : 'accessing' }
KafkaFetchRequest >> isolationLevel [
	"This setting controls the visibility of transactional records. Using READ_UNCOMMITTED (isolation_level = 0) makes all records visible. With READ_COMMITTED (isolation_level = 1), non-transactional and COMMITTED transactional records are visible. To be more concrete, READ_COMMITTED returns all data from offsets smaller than the current LSO (last stable offset), and enables the inclusion of the list of aborted transactions in the result, which allows consumers to discard ABORTED transactional records."

	^ isolationLevel
]

{ #category : 'accessing' }
KafkaFetchRequest >> isolationLevel: anObject [

	isolationLevel := anObject
]

{ #category : 'accessing' }
KafkaFetchRequest >> maxBytes [
	"The maximum bytes to fetch. See KIP-74 for cases where this limit may not be honored."

	^ maxBytes
]

{ #category : 'accessing' }
KafkaFetchRequest >> maxBytes: anObject [

	maxBytes := anObject
]

{ #category : 'accessing' }
KafkaFetchRequest >> maxWaitMs [
	"The maximum time in milliseconds to wait for the response."

	^ maxWaitMs
]

{ #category : 'accessing' }
KafkaFetchRequest >> maxWaitMs: anObject [

	maxWaitMs := anObject
]

{ #category : 'accessing' }
KafkaFetchRequest >> minBytes [
	"The minimum bytes to accumulate in the response."

	^ minBytes
]

{ #category : 'accessing' }
KafkaFetchRequest >> minBytes: anObject [

	minBytes := anObject
]

{ #category : 'accessing' }
KafkaFetchRequest >> rackId [
	"Rack ID of the consumer making this request."

	^ rackId
]

{ #category : 'accessing' }
KafkaFetchRequest >> rackId: anObject [

	rackId := anObject
]

{ #category : 'reading' }
KafkaFetchRequest >> readFrom: aReader version: version [

	version <= 14 ifTrue: [ replicaId := aReader int32 ].
	maxWaitMs := aReader int32.
	minBytes := aReader int32.
	maxBytes := aReader int32.
	isolationLevel := aReader int8.
	version >= 7 ifTrue: [ sessionId := aReader int32 ].
	version >= 7 ifTrue: [ sessionEpoch := aReader int32 ].
	topics := aReader arrayOf: [ KafkaFetchRequestTopic readFrom: aReader version: version ].
	version >= 7 ifTrue: [ forgottenTopicsData := aReader arrayOf: [ KafkaFetchRequestForgottenTopic readFrom: aReader version: version ] ].
	version >= 11 ifTrue: [ rackId := aReader string ].
	self readTagsFrom: aReader version: version
]

{ #category : 'reading' }
KafkaFetchRequest >> readTag: tag from: aReader version: version [

	(tag = 0 and: [ version >= 12 ]) ifTrue: [
		clusterId := aReader nullableString.
		^ true ].
	(tag = 1 and: [ version >= 15 ]) ifTrue: [
		replicaState := KafkaFetchRequestReplicaState readFrom: aReader version: version.
		^ true ].
	^ false
]

{ #category : 'accessing' }
KafkaFetchRequest >> replicaId [
	"The broker ID of the follower, of -1 if this request is from a consumer."

	^ replicaId
]

{ #category : 'accessing' }
KafkaFetchRequest >> replicaId: anObject [

	replicaId := anObject
]

{ #category : 'accessing' }
KafkaFetchRequest >> replicaState [
	"The state of the replica in the follower."

	^ replicaState
]

{ #category : 'accessing' }
KafkaFetchRequest >> replicaState: anObject [

	replicaState := anObject
]

{ #category : 'accessing' }
KafkaFetchRequest >> sessionEpoch [
	"The fetch session epoch, which is used for ordering requests in a session."

	^ sessionEpoch
]

{ #category : 'accessing' }
KafkaFetchRequest >> sessionEpoch: anObject [

	sessionEpoch := anObject
]

{ #category : 'accessing' }
KafkaFetchRequest >> sessionId [
	"The fetch session ID."

	^ sessionId
]

{ #category : 'accessing' }
KafkaFetchRequest >> sessionId: anObject [

	sessionId := anObject
]

{ #category : 'accessing' }
KafkaFetchRequest >> topics [
	"The topics to fetch."

	^ topics
]

{ #category : 'accessing' }
KafkaFetchRequest >> topics: anObject [

	topics := anObject
]

{ #category : 'writing' }
KafkaFetchRequest >> writeOn: aWriter version: version [

	version <= 14
		ifTrue: [ aWriter int32: replicaId ]
		ifFalse: [ replicaId = -1 ifFalse: [ self refuse: 'replicaId' version: version ] ].
	aWriter int32: maxWaitMs.
	aWriter int32: minBytes.
	aWriter int32: maxBytes.
	aWriter int8: isolationLevel.
	version >= 7 ifTrue: [ aWriter int32: sessionId ].
	version >= 7 ifTrue: [ aWriter int32: sessionEpoch ].
	aWriter array: topics do: [ :each | each writeOn: aWriter version: version ].
	version >= 7
		ifTrue: [ aWriter array: forgottenTopicsData do: [ :each | each writeOn: aWriter version: version ] ]
		ifFalse: [ forgottenTopicsData isEmpty ifFalse: [ self refuse: 'forgottenTopicsData' version: version ] ].
	version >= 11 ifTrue: [ aWriter string: rackId ].
	self writeTagsOn: aWriter version: version
]

{ #category : 'writing' }
KafkaFetchRequest >> writeTagsInto: fields version: version [

	version >= 12 ifTrue: [ clusterId ifNotNil: [ self tag: 0 into: fields with: [ :writer | writer nullableString: clusterId ] ] ].
	version >= 15
		ifTrue: [ replicaState = KafkaFetchRequestReplicaState new ifFalse: [ self tag: 1 into: fields with: [ :writer | replicaState writeOn: writer version: version ] ] ]
		ifFalse: [ replicaState = KafkaFetchRequestReplicaState new ifFalse: [ self refuse: 'replicaState' version: version ] ]
]
