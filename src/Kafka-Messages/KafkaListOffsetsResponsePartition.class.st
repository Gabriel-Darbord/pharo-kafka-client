"
I am the part ListOffsetsPartitionResponse of KafkaListOffsetsResponse. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/ListOffsetsResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaListOffsetsResponsePartition',
	#superclass : 'KafkaStruct',
	#instVars : [
		'partitionIndex',
		'errorCode',
		'timestamp',
		'offset',
		'leaderEpoch'
	],
	#category : 'Kafka-Messages-ListOffsets',
	#package : 'Kafka-Messages',
	#tag : 'ListOffsets'
}

{ #category : 'accessing' }
KafkaListOffsetsResponsePartition >> errorCode [
	"The partition error code, or 0 if there was no error."

	^ errorCode
]

{ #category : 'accessing' }
KafkaListOffsetsResponsePartition >> errorCode: anObject [

	errorCode := anObject
]

{ #category : 'initialization' }
KafkaListOffsetsResponsePartition >> initialize [

	super initialize.
	partitionIndex := 0.
	errorCode := 0.
	timestamp := -1.
	offset := -1.
	leaderEpoch := -1
]

{ #category : 'accessing' }
KafkaListOffsetsResponsePartition >> leaderEpoch [
	"The leader epoch associated with the returned offset."

	^ leaderEpoch
]

{ #category : 'accessing' }
KafkaListOffsetsResponsePartition >> leaderEpoch: anObject [

	leaderEpoch := anObject
]

{ #category : 'accessing' }
KafkaListOffsetsResponsePartition >> offset [
	"The returned offset."

	^ offset
]

{ #category : 'accessing' }
KafkaListOffsetsResponsePartition >> offset: anObject [

	offset := anObject
]

{ #category : 'accessing' }
KafkaListOffsetsResponsePartition >> partitionIndex [
	"The partition index."

	^ partitionIndex
]

{ #category : 'accessing' }
KafkaListOffsetsResponsePartition >> partitionIndex: anObject [

	partitionIndex := anObject
]

{ #category : 'reading' }
KafkaListOffsetsResponsePartition >> readFrom: aReader version: version [

	partitionIndex := aReader int32.
	errorCode := aReader int16.
	timestamp := aReader int64.
	offset := aReader int64.
	version >= 4 ifTrue: [ leaderEpoch := aReader int32 ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaListOffsetsResponsePartition >> timestamp [
	"The timestamp associated with the returned offset."

	^ timestamp
]

{ #category : 'accessing' }
KafkaListOffsetsResponsePartition >> timestamp: anObject [

	timestamp := anObject
]

{ #category : 'writing' }
KafkaListOffsetsResponsePartition >> writeOn: aWriter version: version [

	aWriter int32: partitionIndex.
	aWriter int16: errorCode.
	aWriter int64: timestamp.
	aWriter int64: offset.
	version >= 4
		ifTrue: [ aWriter int32: leaderEpoch ]
		ifFalse: [ leaderEpoch = -1 ifFalse: [ self refuse: 'leaderEpoch' version: version ] ].
	self writeTagsOn: aWriter version: version
]
