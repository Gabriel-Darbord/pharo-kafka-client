"
I am the message OffsetForLeaderEpochRequest of Apache Kafka, in the versions 2-4.

```
bytes := KafkaOffsetForLeaderEpochRequest new bytesInVersion: 4.
KafkaOffsetForLeaderEpochRequest fromBytes: bytes version: 4
```

KafkaCodeGenerator wrote me from protocol/messages/OffsetForLeaderEpochRequest.json. Do not change me by hand.
"
Class {
	#name : 'KafkaOffsetForLeaderEpochRequest',
	#superclass : 'KafkaRequest',
	#instVars : [
		'replicaId',
		'topics'
	],
	#category : 'Kafka-Messages-OffsetForLeaderEpoch',
	#package : 'Kafka-Messages',
	#tag : 'OffsetForLeaderEpoch'
}

{ #category : 'accessing' }
KafkaOffsetForLeaderEpochRequest class >> apiKey [

	^ 23
]

{ #category : 'versions' }
KafkaOffsetForLeaderEpochRequest class >> newestVersion [

	^ 4
]

{ #category : 'versions' }
KafkaOffsetForLeaderEpochRequest class >> oldestFlexibleVersion [

	^ 4
]

{ #category : 'versions' }
KafkaOffsetForLeaderEpochRequest class >> oldestVersion [

	^ 2
]

{ #category : 'accessing' }
KafkaOffsetForLeaderEpochRequest class >> responseClass [

	^ KafkaOffsetForLeaderEpochResponse
]

{ #category : 'initialization' }
KafkaOffsetForLeaderEpochRequest >> initialize [

	super initialize.
	replicaId := -2.
	topics := #(  )
]

{ #category : 'reading' }
KafkaOffsetForLeaderEpochRequest >> readFrom: aReader version: version [

	version >= 3 ifTrue: [ replicaId := aReader int32 ].
	topics := aReader arrayOf: [ KafkaOffsetForLeaderEpochRequestOffsetForLeaderTopic readFrom: aReader version: version ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaOffsetForLeaderEpochRequest >> replicaId [
	"The broker ID of the follower, of -1 if this request is from a consumer."

	^ replicaId
]

{ #category : 'accessing' }
KafkaOffsetForLeaderEpochRequest >> replicaId: anObject [

	replicaId := anObject
]

{ #category : 'accessing' }
KafkaOffsetForLeaderEpochRequest >> topics [
	"Each topic to get offsets for."

	^ topics
]

{ #category : 'accessing' }
KafkaOffsetForLeaderEpochRequest >> topics: anObject [

	topics := anObject
]

{ #category : 'writing' }
KafkaOffsetForLeaderEpochRequest >> writeOn: aWriter version: version [

	version >= 3 ifTrue: [ aWriter int32: replicaId ].
	aWriter array: topics do: [ :each | each writeOn: aWriter version: version ].
	self writeTagsOn: aWriter version: version
]
