"
I am the message ListOffsetsRequest of Apache Kafka, in the versions 1-11.

```
bytes := KafkaListOffsetsRequest new bytesInVersion: 11.
KafkaListOffsetsRequest fromBytes: bytes version: 11
```

KafkaCodeGenerator wrote me from protocol/messages/ListOffsetsRequest.json. Do not change me by hand.
"
Class {
	#name : 'KafkaListOffsetsRequest',
	#superclass : 'KafkaRequest',
	#instVars : [
		'replicaId',
		'isolationLevel',
		'topics',
		'timeoutMs'
	],
	#category : 'Kafka-Messages-ListOffsets',
	#package : 'Kafka-Messages',
	#tag : 'ListOffsets'
}

{ #category : 'accessing' }
KafkaListOffsetsRequest class >> apiKey [

	^ 2
]

{ #category : 'versions' }
KafkaListOffsetsRequest class >> newestVersion [

	^ 11
]

{ #category : 'versions' }
KafkaListOffsetsRequest class >> oldestFlexibleVersion [

	^ 6
]

{ #category : 'versions' }
KafkaListOffsetsRequest class >> oldestVersion [

	^ 1
]

{ #category : 'accessing' }
KafkaListOffsetsRequest class >> responseClass [

	^ KafkaListOffsetsResponse
]

{ #category : 'initialization' }
KafkaListOffsetsRequest >> initialize [

	super initialize.
	replicaId := 0.
	isolationLevel := 0.
	topics := #(  ).
	timeoutMs := 0
]

{ #category : 'accessing' }
KafkaListOffsetsRequest >> isolationLevel [
	"This setting controls the visibility of transactional records. Using READ_UNCOMMITTED (isolation_level = 0) makes all records visible. With READ_COMMITTED (isolation_level = 1), non-transactional and COMMITTED transactional records are visible. To be more concrete, READ_COMMITTED returns all data from offsets smaller than the current LSO (last stable offset), and enables the inclusion of the list of aborted transactions in the result, which allows consumers to discard ABORTED transactional records."

	^ isolationLevel
]

{ #category : 'accessing' }
KafkaListOffsetsRequest >> isolationLevel: anObject [

	isolationLevel := anObject
]

{ #category : 'reading' }
KafkaListOffsetsRequest >> readFrom: aReader version: version [

	replicaId := aReader int32.
	version >= 2 ifTrue: [ isolationLevel := aReader int8 ].
	topics := aReader arrayOf: [ KafkaListOffsetsRequestTopic readFrom: aReader version: version ].
	version >= 10 ifTrue: [ timeoutMs := aReader int32 ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaListOffsetsRequest >> replicaId [
	"The broker ID of the requester, or -1 if this request is being made by a normal consumer."

	^ replicaId
]

{ #category : 'accessing' }
KafkaListOffsetsRequest >> replicaId: anObject [

	replicaId := anObject
]

{ #category : 'accessing' }
KafkaListOffsetsRequest >> timeoutMs [
	"The timeout to await a response in milliseconds for requests that require reading from remote storage for topics enabled with tiered storage."

	^ timeoutMs
]

{ #category : 'accessing' }
KafkaListOffsetsRequest >> timeoutMs: anObject [

	timeoutMs := anObject
]

{ #category : 'accessing' }
KafkaListOffsetsRequest >> topics [
	"Each topic in the request."

	^ topics
]

{ #category : 'accessing' }
KafkaListOffsetsRequest >> topics: anObject [

	topics := anObject
]

{ #category : 'writing' }
KafkaListOffsetsRequest >> writeOn: aWriter version: version [

	aWriter int32: replicaId.
	version >= 2
		ifTrue: [ aWriter int8: isolationLevel ]
		ifFalse: [ isolationLevel = 0 ifFalse: [ self refuse: 'isolationLevel' version: version ] ].
	aWriter array: topics do: [ :each | each writeOn: aWriter version: version ].
	version >= 10 ifTrue: [ aWriter int32: timeoutMs ].
	self writeTagsOn: aWriter version: version
]
