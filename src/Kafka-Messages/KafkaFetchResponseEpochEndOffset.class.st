"
I am the part EpochEndOffset of KafkaFetchResponse. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/FetchResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaFetchResponseEpochEndOffset',
	#superclass : 'KafkaStruct',
	#instVars : [
		'epoch',
		'endOffset'
	],
	#category : 'Kafka-Messages-Fetch',
	#package : 'Kafka-Messages',
	#tag : 'Fetch'
}

{ #category : 'accessing' }
KafkaFetchResponseEpochEndOffset >> endOffset [
	"The end offset of the epoch."

	^ endOffset
]

{ #category : 'accessing' }
KafkaFetchResponseEpochEndOffset >> endOffset: anObject [

	endOffset := anObject
]

{ #category : 'accessing' }
KafkaFetchResponseEpochEndOffset >> epoch [
	"The largest epoch."

	^ epoch
]

{ #category : 'accessing' }
KafkaFetchResponseEpochEndOffset >> epoch: anObject [

	epoch := anObject
]

{ #category : 'initialization' }
KafkaFetchResponseEpochEndOffset >> initialize [

	super initialize.
	epoch := -1.
	endOffset := -1
]

{ #category : 'reading' }
KafkaFetchResponseEpochEndOffset >> readFrom: aReader version: version [

	epoch := aReader int32.
	endOffset := aReader int64.
	self readTagsFrom: aReader version: version
]

{ #category : 'writing' }
KafkaFetchResponseEpochEndOffset >> writeOn: aWriter version: version [

	aWriter int32: epoch.
	aWriter int64: endOffset.
	self writeTagsOn: aWriter version: version
]
