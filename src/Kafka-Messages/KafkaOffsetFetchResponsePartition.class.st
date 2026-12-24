"
I am the part OffsetFetchResponsePartition of KafkaOffsetFetchResponse. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/OffsetFetchResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaOffsetFetchResponsePartition',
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
KafkaOffsetFetchResponsePartition >> committedLeaderEpoch [
	"The leader epoch."

	^ committedLeaderEpoch
]

{ #category : 'accessing' }
KafkaOffsetFetchResponsePartition >> committedLeaderEpoch: anObject [

	committedLeaderEpoch := anObject
]

{ #category : 'accessing' }
KafkaOffsetFetchResponsePartition >> committedOffset [
	"The committed message offset."

	^ committedOffset
]

{ #category : 'accessing' }
KafkaOffsetFetchResponsePartition >> committedOffset: anObject [

	committedOffset := anObject
]

{ #category : 'accessing' }
KafkaOffsetFetchResponsePartition >> errorCode [
	"The error code, or 0 if there was no error."

	^ errorCode
]

{ #category : 'accessing' }
KafkaOffsetFetchResponsePartition >> errorCode: anObject [

	errorCode := anObject
]

{ #category : 'initialization' }
KafkaOffsetFetchResponsePartition >> initialize [

	super initialize.
	partitionIndex := 0.
	committedOffset := 0.
	committedLeaderEpoch := -1.
	metadata := ''.
	errorCode := 0
]

{ #category : 'accessing' }
KafkaOffsetFetchResponsePartition >> metadata [
	"The partition metadata."

	^ metadata
]

{ #category : 'accessing' }
KafkaOffsetFetchResponsePartition >> metadata: anObject [

	metadata := anObject
]

{ #category : 'accessing' }
KafkaOffsetFetchResponsePartition >> partitionIndex [
	"The partition index."

	^ partitionIndex
]

{ #category : 'accessing' }
KafkaOffsetFetchResponsePartition >> partitionIndex: anObject [

	partitionIndex := anObject
]

{ #category : 'reading' }
KafkaOffsetFetchResponsePartition >> readFrom: aReader version: version [

	partitionIndex := aReader int32.
	committedOffset := aReader int64.
	version >= 5 ifTrue: [ committedLeaderEpoch := aReader int32 ].
	metadata := aReader nullableString.
	errorCode := aReader int16.
	self readTagsFrom: aReader version: version
]

{ #category : 'writing' }
KafkaOffsetFetchResponsePartition >> writeOn: aWriter version: version [

	aWriter int32: partitionIndex.
	aWriter int64: committedOffset.
	version >= 5 ifTrue: [ aWriter int32: committedLeaderEpoch ].
	aWriter nullableString: metadata.
	aWriter int16: errorCode.
	self writeTagsOn: aWriter version: version
]
