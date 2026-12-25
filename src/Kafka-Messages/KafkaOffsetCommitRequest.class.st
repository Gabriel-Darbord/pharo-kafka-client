"
I am the message OffsetCommitRequest of Apache Kafka, in the versions 2-10.

```
bytes := KafkaOffsetCommitRequest new bytesInVersion: 10.
KafkaOffsetCommitRequest fromBytes: bytes version: 10
```

KafkaCodeGenerator wrote me from protocol/messages/OffsetCommitRequest.json. Do not change me by hand.
"
Class {
	#name : 'KafkaOffsetCommitRequest',
	#superclass : 'KafkaRequest',
	#instVars : [
		'groupId',
		'generationIdOrMemberEpoch',
		'memberId',
		'groupInstanceId',
		'retentionTimeMs',
		'topics'
	],
	#category : 'Kafka-Messages-OffsetCommit',
	#package : 'Kafka-Messages',
	#tag : 'OffsetCommit'
}

{ #category : 'accessing' }
KafkaOffsetCommitRequest class >> apiKey [

	^ 8
]

{ #category : 'versions' }
KafkaOffsetCommitRequest class >> newestVersion [

	^ 10
]

{ #category : 'versions' }
KafkaOffsetCommitRequest class >> oldestFlexibleVersion [

	^ 8
]

{ #category : 'versions' }
KafkaOffsetCommitRequest class >> oldestVersion [

	^ 2
]

{ #category : 'accessing' }
KafkaOffsetCommitRequest class >> responseClass [

	^ KafkaOffsetCommitResponse
]

{ #category : 'accessing' }
KafkaOffsetCommitRequest >> generationIdOrMemberEpoch [
	"The generation of the group if using the classic group protocol or the member epoch if using the consumer protocol."

	^ generationIdOrMemberEpoch
]

{ #category : 'accessing' }
KafkaOffsetCommitRequest >> generationIdOrMemberEpoch: anObject [

	generationIdOrMemberEpoch := anObject
]

{ #category : 'accessing' }
KafkaOffsetCommitRequest >> groupId [
	"The unique group identifier."

	^ groupId
]

{ #category : 'accessing' }
KafkaOffsetCommitRequest >> groupId: anObject [

	groupId := anObject
]

{ #category : 'accessing' }
KafkaOffsetCommitRequest >> groupInstanceId [
	"The unique identifier of the consumer instance provided by end user."

	^ groupInstanceId
]

{ #category : 'accessing' }
KafkaOffsetCommitRequest >> groupInstanceId: anObject [

	groupInstanceId := anObject
]

{ #category : 'initialization' }
KafkaOffsetCommitRequest >> initialize [

	super initialize.
	groupId := ''.
	generationIdOrMemberEpoch := -1.
	memberId := ''.
	retentionTimeMs := -1.
	topics := #(  )
]

{ #category : 'accessing' }
KafkaOffsetCommitRequest >> memberId [
	"The member ID assigned by the group coordinator."

	^ memberId
]

{ #category : 'accessing' }
KafkaOffsetCommitRequest >> memberId: anObject [

	memberId := anObject
]

{ #category : 'reading' }
KafkaOffsetCommitRequest >> readFrom: aReader version: version [

	groupId := aReader string.
	generationIdOrMemberEpoch := aReader int32.
	memberId := aReader string.
	version >= 7 ifTrue: [ groupInstanceId := aReader nullableString ].
	version <= 4 ifTrue: [ retentionTimeMs := aReader int64 ].
	topics := aReader arrayOf: [ KafkaOffsetCommitRequestTopic readFrom: aReader version: version ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaOffsetCommitRequest >> retentionTimeMs [
	"The time period in ms to retain the offset."

	^ retentionTimeMs
]

{ #category : 'accessing' }
KafkaOffsetCommitRequest >> retentionTimeMs: anObject [

	retentionTimeMs := anObject
]

{ #category : 'accessing' }
KafkaOffsetCommitRequest >> topics [
	"The topics to commit offsets for."

	^ topics
]

{ #category : 'accessing' }
KafkaOffsetCommitRequest >> topics: anObject [

	topics := anObject
]

{ #category : 'writing' }
KafkaOffsetCommitRequest >> writeOn: aWriter version: version [

	aWriter string: groupId.
	aWriter int32: generationIdOrMemberEpoch.
	aWriter string: memberId.
	version >= 7
		ifTrue: [ aWriter nullableString: groupInstanceId ]
		ifFalse: [ groupInstanceId ifNotNil: [ self refuse: 'groupInstanceId' version: version ] ].
	version <= 4 ifTrue: [ aWriter int64: retentionTimeMs ].
	aWriter array: topics do: [ :each | each writeOn: aWriter version: version ].
	self writeTagsOn: aWriter version: version
]
