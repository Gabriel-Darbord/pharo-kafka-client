"
I am the part OffsetFetchResponseGroup of KafkaOffsetFetchResponse. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/OffsetFetchResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaOffsetFetchResponseGroup',
	#superclass : 'KafkaStruct',
	#instVars : [
		'groupId',
		'topics',
		'errorCode'
	],
	#category : 'Kafka-Messages-OffsetFetch',
	#package : 'Kafka-Messages',
	#tag : 'OffsetFetch'
}

{ #category : 'accessing' }
KafkaOffsetFetchResponseGroup >> errorCode [
	"The group-level error code, or 0 if there was no error."

	^ errorCode
]

{ #category : 'accessing' }
KafkaOffsetFetchResponseGroup >> errorCode: anObject [

	errorCode := anObject
]

{ #category : 'accessing' }
KafkaOffsetFetchResponseGroup >> groupId [
	"The group ID."

	^ groupId
]

{ #category : 'accessing' }
KafkaOffsetFetchResponseGroup >> groupId: anObject [

	groupId := anObject
]

{ #category : 'initialization' }
KafkaOffsetFetchResponseGroup >> initialize [

	super initialize.
	groupId := ''.
	topics := #(  ).
	errorCode := 0
]

{ #category : 'reading' }
KafkaOffsetFetchResponseGroup >> readFrom: aReader version: version [

	groupId := aReader string.
	topics := aReader arrayOf: [ KafkaOffsetFetchResponseTopics readFrom: aReader version: version ].
	errorCode := aReader int16.
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaOffsetFetchResponseGroup >> topics [
	"The responses per topic."

	^ topics
]

{ #category : 'accessing' }
KafkaOffsetFetchResponseGroup >> topics: anObject [

	topics := anObject
]

{ #category : 'writing' }
KafkaOffsetFetchResponseGroup >> writeOn: aWriter version: version [

	aWriter string: groupId.
	aWriter array: topics do: [ :each | each writeOn: aWriter version: version ].
	aWriter int16: errorCode.
	self writeTagsOn: aWriter version: version
]
