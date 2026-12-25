"
I am the part AbortedTransaction of KafkaFetchResponse. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/FetchResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaFetchResponseAbortedTransaction',
	#superclass : 'KafkaStruct',
	#instVars : [
		'producerId',
		'firstOffset'
	],
	#category : 'Kafka-Messages-Fetch',
	#package : 'Kafka-Messages',
	#tag : 'Fetch'
}

{ #category : 'accessing' }
KafkaFetchResponseAbortedTransaction >> firstOffset [
	"The first offset in the aborted transaction."

	^ firstOffset
]

{ #category : 'accessing' }
KafkaFetchResponseAbortedTransaction >> firstOffset: anObject [

	firstOffset := anObject
]

{ #category : 'initialization' }
KafkaFetchResponseAbortedTransaction >> initialize [

	super initialize.
	producerId := 0.
	firstOffset := 0
]

{ #category : 'accessing' }
KafkaFetchResponseAbortedTransaction >> producerId [
	"The producer id associated with the aborted transaction."

	^ producerId
]

{ #category : 'accessing' }
KafkaFetchResponseAbortedTransaction >> producerId: anObject [

	producerId := anObject
]

{ #category : 'reading' }
KafkaFetchResponseAbortedTransaction >> readFrom: aReader version: version [

	producerId := aReader int64.
	firstOffset := aReader int64.
	self readTagsFrom: aReader version: version
]

{ #category : 'writing' }
KafkaFetchResponseAbortedTransaction >> writeOn: aWriter version: version [

	aWriter int64: producerId.
	aWriter int64: firstOffset.
	self writeTagsOn: aWriter version: version
]
