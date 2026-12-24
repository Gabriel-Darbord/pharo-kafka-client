"
I am the part TxnOffsetCommitRequestTopic of KafkaTxnOffsetCommitRequest. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/TxnOffsetCommitRequest.json. Do not change me by hand.
"
Class {
	#name : 'KafkaTxnOffsetCommitRequestTopic',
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
KafkaTxnOffsetCommitRequestTopic >> initialize [

	super initialize.
	name := ''.
	topicId := UUID nilUUID.
	partitions := #(  )
]

{ #category : 'accessing' }
KafkaTxnOffsetCommitRequestTopic >> name [
	"The topic name."

	^ name
]

{ #category : 'accessing' }
KafkaTxnOffsetCommitRequestTopic >> name: anObject [

	name := anObject
]

{ #category : 'accessing' }
KafkaTxnOffsetCommitRequestTopic >> partitions [
	"The partitions inside the topic that we want to commit offsets for."

	^ partitions
]

{ #category : 'accessing' }
KafkaTxnOffsetCommitRequestTopic >> partitions: anObject [

	partitions := anObject
]

{ #category : 'reading' }
KafkaTxnOffsetCommitRequestTopic >> readFrom: aReader version: version [

	version <= 5 ifTrue: [ name := aReader string ].
	version >= 6 ifTrue: [ topicId := aReader uuid ].
	partitions := aReader arrayOf: [ KafkaTxnOffsetCommitRequestPartition readFrom: aReader version: version ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaTxnOffsetCommitRequestTopic >> topicId [
	"The topic ID."

	^ topicId
]

{ #category : 'accessing' }
KafkaTxnOffsetCommitRequestTopic >> topicId: anObject [

	topicId := anObject
]

{ #category : 'writing' }
KafkaTxnOffsetCommitRequestTopic >> writeOn: aWriter version: version [

	version <= 5 ifTrue: [ aWriter string: name ].
	version >= 6 ifTrue: [ aWriter uuid: topicId ].
	aWriter array: partitions do: [ :each | each writeOn: aWriter version: version ].
	self writeTagsOn: aWriter version: version
]
