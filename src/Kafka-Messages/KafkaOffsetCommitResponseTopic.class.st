"
I am the part OffsetCommitResponseTopic of KafkaOffsetCommitResponse. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/OffsetCommitResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaOffsetCommitResponseTopic',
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
KafkaOffsetCommitResponseTopic >> initialize [

	super initialize.
	name := ''.
	topicId := UUID nilUUID.
	partitions := #(  )
]

{ #category : 'accessing' }
KafkaOffsetCommitResponseTopic >> name [
	"The topic name."

	^ name
]

{ #category : 'accessing' }
KafkaOffsetCommitResponseTopic >> name: anObject [

	name := anObject
]

{ #category : 'accessing' }
KafkaOffsetCommitResponseTopic >> partitions [
	"The responses for each partition in the topic."

	^ partitions
]

{ #category : 'accessing' }
KafkaOffsetCommitResponseTopic >> partitions: anObject [

	partitions := anObject
]

{ #category : 'reading' }
KafkaOffsetCommitResponseTopic >> readFrom: aReader version: version [

	version <= 9 ifTrue: [ name := aReader string ].
	version >= 10 ifTrue: [ topicId := aReader uuid ].
	partitions := aReader arrayOf: [ KafkaOffsetCommitResponsePartition readFrom: aReader version: version ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaOffsetCommitResponseTopic >> topicId [
	"The topic ID."

	^ topicId
]

{ #category : 'accessing' }
KafkaOffsetCommitResponseTopic >> topicId: anObject [

	topicId := anObject
]

{ #category : 'writing' }
KafkaOffsetCommitResponseTopic >> writeOn: aWriter version: version [

	version <= 9 ifTrue: [ aWriter string: name ].
	version >= 10 ifTrue: [ aWriter uuid: topicId ].
	aWriter array: partitions do: [ :each | each writeOn: aWriter version: version ].
	self writeTagsOn: aWriter version: version
]
