"
I am the part OffsetCommitRequestTopic of KafkaOffsetCommitRequest. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/OffsetCommitRequest.json. Do not change me by hand.
"
Class {
	#name : 'KafkaOffsetCommitRequestTopic',
	#superclass : 'KafkaStruct',
	#instVars : [
		'name',
		'topicId',
		'partitions'
	],
	#category : 'Kafka-Messages-OffsetCommit',
	#package : 'Kafka-Messages',
	#tag : 'OffsetCommit'
}

{ #category : 'initialization' }
KafkaOffsetCommitRequestTopic >> initialize [

	super initialize.
	name := ''.
	topicId := UUID nilUUID.
	partitions := #(  )
]

{ #category : 'accessing' }
KafkaOffsetCommitRequestTopic >> name [
	"The topic name."

	^ name
]

{ #category : 'accessing' }
KafkaOffsetCommitRequestTopic >> name: anObject [

	name := anObject
]

{ #category : 'accessing' }
KafkaOffsetCommitRequestTopic >> partitions [
	"Each partition to commit offsets for."

	^ partitions
]

{ #category : 'accessing' }
KafkaOffsetCommitRequestTopic >> partitions: anObject [

	partitions := anObject
]

{ #category : 'reading' }
KafkaOffsetCommitRequestTopic >> readFrom: aReader version: version [

	version <= 9 ifTrue: [ name := aReader string ].
	version >= 10 ifTrue: [ topicId := aReader uuid ].
	partitions := aReader arrayOf: [ KafkaOffsetCommitRequestPartition readFrom: aReader version: version ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaOffsetCommitRequestTopic >> topicId [
	"The topic ID."

	^ topicId
]

{ #category : 'accessing' }
KafkaOffsetCommitRequestTopic >> topicId: anObject [

	topicId := anObject
]

{ #category : 'writing' }
KafkaOffsetCommitRequestTopic >> writeOn: aWriter version: version [

	version <= 9 ifTrue: [ aWriter string: name ].
	version >= 10 ifTrue: [ aWriter uuid: topicId ].
	aWriter array: partitions do: [ :each | each writeOn: aWriter version: version ].
	self writeTagsOn: aWriter version: version
]
