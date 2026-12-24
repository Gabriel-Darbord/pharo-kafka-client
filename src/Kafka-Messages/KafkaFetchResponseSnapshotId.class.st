"
I am the part SnapshotId of KafkaFetchResponse. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/FetchResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaFetchResponseSnapshotId',
	#superclass : 'KafkaStruct',
	#instVars : [
		'endOffset',
		'epoch'
	],
	#category : 'Kafka-Messages-Fetch',
	#package : 'Kafka-Messages',
	#tag : 'Fetch'
}

{ #category : 'accessing' }
KafkaFetchResponseSnapshotId >> endOffset [
	"The end offset of the epoch."

	^ endOffset
]

{ #category : 'accessing' }
KafkaFetchResponseSnapshotId >> endOffset: anObject [

	endOffset := anObject
]

{ #category : 'accessing' }
KafkaFetchResponseSnapshotId >> epoch [
	"The largest epoch."

	^ epoch
]

{ #category : 'accessing' }
KafkaFetchResponseSnapshotId >> epoch: anObject [

	epoch := anObject
]

{ #category : 'initialization' }
KafkaFetchResponseSnapshotId >> initialize [

	super initialize.
	endOffset := -1.
	epoch := -1
]

{ #category : 'reading' }
KafkaFetchResponseSnapshotId >> readFrom: aReader version: version [

	endOffset := aReader int64.
	epoch := aReader int32.
	self readTagsFrom: aReader version: version
]

{ #category : 'writing' }
KafkaFetchResponseSnapshotId >> writeOn: aWriter version: version [

	aWriter int64: endOffset.
	aWriter int32: epoch.
	self writeTagsOn: aWriter version: version
]
