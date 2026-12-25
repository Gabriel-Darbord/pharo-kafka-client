"
I am the part OffsetFetchResponsePartitions of KafkaOffsetFetchResponse. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/OffsetFetchResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaOffsetFetchResponsePartitions',
	#superclass : 'KafkaStruct',
	#instVars : [
		'partitionIndex',
		'committedOffset',
		'committedLeaderEpoch',
		'metadata',
		'errorCode'
	],
	#category : 'Kafka-Messages-OffsetFetch',
	#package : 'Kafka-Messages',
	#tag : 'OffsetFetch'
}

{ #category : 'accessing' }
KafkaOffsetFetchResponsePartitions >> committedLeaderEpoch [
	"The leader epoch."

	^ committedLeaderEpoch
]

{ #category : 'accessing' }
KafkaOffsetFetchResponsePartitions >> committedLeaderEpoch: anObject [

	committedLeaderEpoch := anObject
]

{ #category : 'accessing' }
KafkaOffsetFetchResponsePartitions >> committedOffset [
	"The committed message offset."

	^ committedOffset
]

{ #category : 'accessing' }
KafkaOffsetFetchResponsePartitions >> committedOffset: anObject [

	committedOffset := anObject
]

{ #category : 'accessing' }
KafkaOffsetFetchResponsePartitions >> errorCode [
	"The partition-level error code, or 0 if there was no error."

	^ errorCode
]

{ #category : 'accessing' }
KafkaOffsetFetchResponsePartitions >> errorCode: anObject [

	errorCode := anObject
]

{ #category : 'initialization' }
KafkaOffsetFetchResponsePartitions >> initialize [

	super initialize.
	partitionIndex := 0.
	committedOffset := 0.
	committedLeaderEpoch := -1.
	metadata := ''.
	errorCode := 0
]

{ #category : 'accessing' }
KafkaOffsetFetchResponsePartitions >> metadata [
	"The partition metadata."

	^ metadata
]

{ #category : 'accessing' }
KafkaOffsetFetchResponsePartitions >> metadata: anObject [

	metadata := anObject
]

{ #category : 'accessing' }
KafkaOffsetFetchResponsePartitions >> partitionIndex [
	"The partition index."

	^ partitionIndex
]

{ #category : 'accessing' }
KafkaOffsetFetchResponsePartitions >> partitionIndex: anObject [

	partitionIndex := anObject
]

{ #category : 'reading' }
KafkaOffsetFetchResponsePartitions >> readFrom: aReader version: version [

	partitionIndex := aReader int32.
	committedOffset := aReader int64.
	committedLeaderEpoch := aReader int32.
	metadata := aReader nullableString.
	errorCode := aReader int16.
	self readTagsFrom: aReader version: version
]

{ #category : 'writing' }
KafkaOffsetFetchResponsePartitions >> writeOn: aWriter version: version [

	aWriter int32: partitionIndex.
	aWriter int64: committedOffset.
	aWriter int32: committedLeaderEpoch.
	aWriter nullableString: metadata.
	aWriter int16: errorCode.
	self writeTagsOn: aWriter version: version
]
