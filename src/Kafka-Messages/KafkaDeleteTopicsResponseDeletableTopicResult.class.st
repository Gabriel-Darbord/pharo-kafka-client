"
I am the part DeletableTopicResult of KafkaDeleteTopicsResponse. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/DeleteTopicsResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaDeleteTopicsResponseDeletableTopicResult',
	#superclass : 'KafkaStruct',
	#instVars : [
		'name',
		'topicId',
		'errorCode',
		'errorMessage'
	],
	#category : 'Kafka-Messages-DeleteTopics',
	#package : 'Kafka-Messages',
	#tag : 'DeleteTopics'
}

{ #category : 'accessing' }
KafkaDeleteTopicsResponseDeletableTopicResult >> errorCode [
	"The deletion error, or 0 if the deletion succeeded."

	^ errorCode
]

{ #category : 'accessing' }
KafkaDeleteTopicsResponseDeletableTopicResult >> errorCode: anObject [

	errorCode := anObject
]

{ #category : 'accessing' }
KafkaDeleteTopicsResponseDeletableTopicResult >> errorMessage [
	"The error message, or null if there was no error."

	^ errorMessage
]

{ #category : 'accessing' }
KafkaDeleteTopicsResponseDeletableTopicResult >> errorMessage: anObject [

	errorMessage := anObject
]

{ #category : 'initialization' }
KafkaDeleteTopicsResponseDeletableTopicResult >> initialize [

	super initialize.
	name := ''.
	topicId := UUID nilUUID.
	errorCode := 0
]

{ #category : 'accessing' }
KafkaDeleteTopicsResponseDeletableTopicResult >> name [
	"The topic name."

	^ name
]

{ #category : 'accessing' }
KafkaDeleteTopicsResponseDeletableTopicResult >> name: anObject [

	name := anObject
]

{ #category : 'reading' }
KafkaDeleteTopicsResponseDeletableTopicResult >> readFrom: aReader version: version [

	name := aReader nullableString.
	(version >= 6 or: [ name isNotNil ]) ifFalse: [ aReader missing: 'name' ].
	version >= 6 ifTrue: [ topicId := aReader uuid ].
	errorCode := aReader int16.
	version >= 5 ifTrue: [ errorMessage := aReader nullableString ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaDeleteTopicsResponseDeletableTopicResult >> topicId [
	"The unique topic ID."

	^ topicId
]

{ #category : 'accessing' }
KafkaDeleteTopicsResponseDeletableTopicResult >> topicId: anObject [

	topicId := anObject
]

{ #category : 'writing' }
KafkaDeleteTopicsResponseDeletableTopicResult >> writeOn: aWriter version: version [

	(version >= 6 or: [ name isNotNil ]) ifFalse: [ self refuse: 'nil as name' version: version ].
	aWriter nullableString: name.
	version >= 6 ifTrue: [ aWriter uuid: topicId ].
	aWriter int16: errorCode.
	version >= 5 ifTrue: [ aWriter nullableString: errorMessage ].
	self writeTagsOn: aWriter version: version
]
