"
I am the part OffsetForLeaderTopicResult of KafkaOffsetForLeaderEpochResponse. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/OffsetForLeaderEpochResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaOffsetForLeaderEpochResponseOffsetForLeaderTopicResult',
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
KafkaOffsetForLeaderEpochResponseOffsetForLeaderTopicResult >> initialize [

	super initialize.
	topic := ''.
	partitions := #(  )
]

{ #category : 'accessing' }
KafkaOffsetForLeaderEpochResponseOffsetForLeaderTopicResult >> partitions [
	"Each partition in the topic we fetched offsets for."

	^ partitions
]

{ #category : 'accessing' }
KafkaOffsetForLeaderEpochResponseOffsetForLeaderTopicResult >> partitions: anObject [

	partitions := anObject
]

{ #category : 'reading' }
KafkaOffsetForLeaderEpochResponseOffsetForLeaderTopicResult >> readFrom: aReader version: version [

	topic := aReader string.
	partitions := aReader arrayOf: [ KafkaOffsetForLeaderEpochResponseEpochEndOffset readFrom: aReader version: version ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaOffsetForLeaderEpochResponseOffsetForLeaderTopicResult >> topic [
	"The topic name."

	^ topic
]

{ #category : 'accessing' }
KafkaOffsetForLeaderEpochResponseOffsetForLeaderTopicResult >> topic: anObject [

	topic := anObject
]

{ #category : 'writing' }
KafkaOffsetForLeaderEpochResponseOffsetForLeaderTopicResult >> writeOn: aWriter version: version [

	aWriter string: topic.
	aWriter array: partitions do: [ :each | each writeOn: aWriter version: version ].
	self writeTagsOn: aWriter version: version
]
