"
I am the part ListOffsetsPartition of KafkaListOffsetsRequest. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/ListOffsetsRequest.json. Do not change me by hand.
"
Class {
	#name : 'KafkaListOffsetsRequestPartition',
	#superclass : 'KafkaStruct',
	#instVars : [
		'partitionIndex',
		'currentLeaderEpoch',
		'timestamp'
	],
	#category : 'Kafka-Messages-ListOffsets',
	#package : 'Kafka-Messages',
	#tag : 'ListOffsets'
}

{ #category : 'accessing' }
KafkaListOffsetsRequestPartition >> currentLeaderEpoch [
	"The current leader epoch."

	^ currentLeaderEpoch
]

{ #category : 'accessing' }
KafkaListOffsetsRequestPartition >> currentLeaderEpoch: anObject [

	currentLeaderEpoch := anObject
]

{ #category : 'initialization' }
KafkaListOffsetsRequestPartition >> initialize [

	super initialize.
	partitionIndex := 0.
	currentLeaderEpoch := -1.
	timestamp := 0
]

{ #category : 'accessing' }
KafkaListOffsetsRequestPartition >> partitionIndex [
	"The partition index."

	^ partitionIndex
]

{ #category : 'accessing' }
KafkaListOffsetsRequestPartition >> partitionIndex: anObject [

	partitionIndex := anObject
]

{ #category : 'reading' }
KafkaListOffsetsRequestPartition >> readFrom: aReader version: version [

	partitionIndex := aReader int32.
	version >= 4 ifTrue: [ currentLeaderEpoch := aReader int32 ].
	timestamp := aReader int64.
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaListOffsetsRequestPartition >> timestamp [
	"The current timestamp."

	^ timestamp
]

{ #category : 'accessing' }
KafkaListOffsetsRequestPartition >> timestamp: anObject [

	timestamp := anObject
]

{ #category : 'writing' }
KafkaListOffsetsRequestPartition >> writeOn: aWriter version: version [

	aWriter int32: partitionIndex.
	version >= 4 ifTrue: [ aWriter int32: currentLeaderEpoch ].
	aWriter int64: timestamp.
	self writeTagsOn: aWriter version: version
]
