"
I am the part OffsetForLeaderTopic of KafkaOffsetForLeaderEpochRequest. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/OffsetForLeaderEpochRequest.json. Do not change me by hand.
"
Class {
	#name : 'KafkaOffsetForLeaderEpochRequestOffsetForLeaderTopic',
	#superclass : 'KafkaStruct',
	#instVars : [
		'topic',
		'partitions'
	],
	#category : 'Kafka-Messages-OffsetForLeaderEpoch',
	#package : 'Kafka-Messages',
	#tag : 'OffsetForLeaderEpoch'
}

{ #category : 'initialization' }
KafkaOffsetForLeaderEpochRequestOffsetForLeaderTopic >> initialize [

	super initialize.
	topic := ''.
	partitions := #(  )
]

{ #category : 'accessing' }
KafkaOffsetForLeaderEpochRequestOffsetForLeaderTopic >> partitions [
	"Each partition to get offsets for."

	^ partitions
]

{ #category : 'accessing' }
KafkaOffsetForLeaderEpochRequestOffsetForLeaderTopic >> partitions: anObject [

	partitions := anObject
]

{ #category : 'reading' }
KafkaOffsetForLeaderEpochRequestOffsetForLeaderTopic >> readFrom: aReader version: version [

	topic := aReader string.
	partitions := aReader arrayOf: [ KafkaOffsetForLeaderEpochRequestOffsetForLeaderPartition readFrom: aReader version: version ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaOffsetForLeaderEpochRequestOffsetForLeaderTopic >> topic [
	"The topic name."

	^ topic
]

{ #category : 'accessing' }
KafkaOffsetForLeaderEpochRequestOffsetForLeaderTopic >> topic: anObject [

	topic := anObject
]

{ #category : 'writing' }
KafkaOffsetForLeaderEpochRequestOffsetForLeaderTopic >> writeOn: aWriter version: version [

	aWriter string: topic.
	aWriter array: partitions do: [ :each | each writeOn: aWriter version: version ].
	self writeTagsOn: aWriter version: version
]
