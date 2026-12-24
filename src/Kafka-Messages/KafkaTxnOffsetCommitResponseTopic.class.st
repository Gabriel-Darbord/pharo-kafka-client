"
I am the part TxnOffsetCommitResponseTopic of KafkaTxnOffsetCommitResponse. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/TxnOffsetCommitResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaTxnOffsetCommitResponseTopic',
	#superclass : 'KafkaStruct',
	#instVars : [
		'name',
		'topicId',
		'partitions'
	],
	#category : 'Kafka-Messages-TxnOffsetCommit',
	#package : 'Kafka-Messages',
	#tag : 'TxnOffsetCommit'
}

{ #category : 'initialization' }
KafkaTxnOffsetCommitResponseTopic >> initialize [

	super initialize.
	name := ''.
	topicId := UUID nilUUID.
	partitions := #(  )
]

{ #category : 'accessing' }
KafkaTxnOffsetCommitResponseTopic >> name [
	"The topic name."

	^ name
]

{ #category : 'accessing' }
KafkaTxnOffsetCommitResponseTopic >> name: anObject [

	name := anObject
]

{ #category : 'accessing' }
KafkaTxnOffsetCommitResponseTopic >> partitions [
	"The responses for each partition in the topic."

	^ partitions
]

{ #category : 'accessing' }
KafkaTxnOffsetCommitResponseTopic >> partitions: anObject [

	partitions := anObject
]

{ #category : 'reading' }
KafkaTxnOffsetCommitResponseTopic >> readFrom: aReader version: version [

	version <= 5 ifTrue: [ name := aReader string ].
	version >= 6 ifTrue: [ topicId := aReader uuid ].
	partitions := aReader arrayOf: [ KafkaTxnOffsetCommitResponsePartition readFrom: aReader version: version ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaTxnOffsetCommitResponseTopic >> topicId [
	"The topic ID."

	^ topicId
]

{ #category : 'accessing' }
KafkaTxnOffsetCommitResponseTopic >> topicId: anObject [

	topicId := anObject
]

{ #category : 'writing' }
KafkaTxnOffsetCommitResponseTopic >> writeOn: aWriter version: version [

	version <= 5 ifTrue: [ aWriter string: name ].
	version >= 6 ifTrue: [ aWriter uuid: topicId ].
	aWriter array: partitions do: [ :each | each writeOn: aWriter version: version ].
	self writeTagsOn: aWriter version: version
]
