"
I am the message TxnOffsetCommitRequest of Apache Kafka, in the versions 0-6.

```
bytes := KafkaTxnOffsetCommitRequest new bytesInVersion: 6.
KafkaTxnOffsetCommitRequest fromBytes: bytes version: 6
```

KafkaCodeGenerator wrote me from protocol/messages/TxnOffsetCommitRequest.json. Do not change me by hand.
"
Class {
	#name : 'KafkaTxnOffsetCommitRequest',
	#superclass : 'KafkaRequest',
	#instVars : [
		'transactionalId',
		'groupId',
		'producerId',
		'producerEpoch',
		'generationIdOrMemberEpoch',
		'memberId',
		'groupInstanceId',
		'topics'
	],
	#category : 'Kafka-Messages-TxnOffsetCommit',
	#package : 'Kafka-Messages',
	#tag : 'TxnOffsetCommit'
}

{ #category : 'accessing' }
KafkaTxnOffsetCommitRequest class >> apiKey [

	^ 28
]

{ #category : 'versions' }
KafkaTxnOffsetCommitRequest class >> newestVersion [

	^ 6
]

{ #category : 'versions' }
KafkaTxnOffsetCommitRequest class >> oldestFlexibleVersion [

	^ 3
]

{ #category : 'versions' }
KafkaTxnOffsetCommitRequest class >> oldestVersion [

	^ 0
]

{ #category : 'accessing' }
KafkaTxnOffsetCommitRequest class >> responseClass [

	^ KafkaTxnOffsetCommitResponse
]

{ #category : 'accessing' }
KafkaTxnOffsetCommitRequest >> generationIdOrMemberEpoch [
	"The generation of the group if using the classic group protocol or the member epoch if using the consumer protocol."

	^ generationIdOrMemberEpoch
]

{ #category : 'accessing' }
KafkaTxnOffsetCommitRequest >> generationIdOrMemberEpoch: anObject [

	generationIdOrMemberEpoch := anObject
]

{ #category : 'accessing' }
KafkaTxnOffsetCommitRequest >> groupId [
	"The ID of the group."

	^ groupId
]

{ #category : 'accessing' }
KafkaTxnOffsetCommitRequest >> groupId: anObject [

	groupId := anObject
]

{ #category : 'accessing' }
KafkaTxnOffsetCommitRequest >> groupInstanceId [
	"The unique identifier of the consumer instance provided by end user."

	^ groupInstanceId
]

{ #category : 'accessing' }
KafkaTxnOffsetCommitRequest >> groupInstanceId: anObject [

	groupInstanceId := anObject
]

{ #category : 'initialization' }
KafkaTxnOffsetCommitRequest >> initialize [

	super initialize.
	transactionalId := ''.
	groupId := ''.
	producerId := 0.
	producerEpoch := 0.
	generationIdOrMemberEpoch := -1.
	memberId := ''.
	topics := #(  )
]

{ #category : 'accessing' }
KafkaTxnOffsetCommitRequest >> memberId [
	"The member ID assigned by the group coordinator."

	^ memberId
]

{ #category : 'accessing' }
KafkaTxnOffsetCommitRequest >> memberId: anObject [

	memberId := anObject
]

{ #category : 'accessing' }
KafkaTxnOffsetCommitRequest >> producerEpoch [
	"The current epoch associated with the producer ID."

	^ producerEpoch
]

{ #category : 'accessing' }
KafkaTxnOffsetCommitRequest >> producerEpoch: anObject [

	producerEpoch := anObject
]

{ #category : 'accessing' }
KafkaTxnOffsetCommitRequest >> producerId [
	"The current producer ID in use by the transactional ID."

	^ producerId
]

{ #category : 'accessing' }
KafkaTxnOffsetCommitRequest >> producerId: anObject [

	producerId := anObject
]

{ #category : 'reading' }
KafkaTxnOffsetCommitRequest >> readFrom: aReader version: version [

	transactionalId := aReader string.
	groupId := aReader string.
	producerId := aReader int64.
	producerEpoch := aReader int16.
	version >= 3 ifTrue: [ generationIdOrMemberEpoch := aReader int32 ].
	version >= 3 ifTrue: [ memberId := aReader string ].
	version >= 3 ifTrue: [ groupInstanceId := aReader nullableString ].
	topics := aReader arrayOf: [ KafkaTxnOffsetCommitRequestTopic readFrom: aReader version: version ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaTxnOffsetCommitRequest >> topics [
	"Each topic that we want to commit offsets for."

	^ topics
]

{ #category : 'accessing' }
KafkaTxnOffsetCommitRequest >> topics: anObject [

	topics := anObject
]

{ #category : 'accessing' }
KafkaTxnOffsetCommitRequest >> transactionalId [
	"The ID of the transaction."

	^ transactionalId
]

{ #category : 'accessing' }
KafkaTxnOffsetCommitRequest >> transactionalId: anObject [

	transactionalId := anObject
]

{ #category : 'writing' }
KafkaTxnOffsetCommitRequest >> writeOn: aWriter version: version [

	aWriter string: transactionalId.
	aWriter string: groupId.
	aWriter int64: producerId.
	aWriter int16: producerEpoch.
	version >= 3
		ifTrue: [ aWriter int32: generationIdOrMemberEpoch ]
		ifFalse: [ generationIdOrMemberEpoch = -1 ifFalse: [ self refuse: 'generationIdOrMemberEpoch' version: version ] ].
	version >= 3
		ifTrue: [ aWriter string: memberId ]
		ifFalse: [ memberId = '' ifFalse: [ self refuse: 'memberId' version: version ] ].
	version >= 3
		ifTrue: [ aWriter nullableString: groupInstanceId ]
		ifFalse: [ groupInstanceId ifNotNil: [ self refuse: 'groupInstanceId' version: version ] ].
	aWriter array: topics do: [ :each | each writeOn: aWriter version: version ].
	self writeTagsOn: aWriter version: version
]
