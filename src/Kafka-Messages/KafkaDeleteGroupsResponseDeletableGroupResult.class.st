"
I am the part DeletableGroupResult of KafkaDeleteGroupsResponse. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/DeleteGroupsResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaDeleteGroupsResponseDeletableGroupResult',
	#superclass : 'KafkaStruct',
	#instVars : [
		'groupId',
		'errorCode',
		'errorMessage'
	],
	#category : 'Kafka-Messages-DeleteGroups',
	#package : 'Kafka-Messages',
	#tag : 'DeleteGroups'
}

{ #category : 'accessing' }
KafkaDeleteGroupsResponseDeletableGroupResult >> errorCode [
	"The deletion error, or 0 if the deletion succeeded."

	^ errorCode
]

{ #category : 'accessing' }
KafkaDeleteGroupsResponseDeletableGroupResult >> errorCode: anObject [

	errorCode := anObject
]

{ #category : 'accessing' }
KafkaDeleteGroupsResponseDeletableGroupResult >> errorMessage [
	"The error message, or null if there was no error."

	^ errorMessage
]

{ #category : 'accessing' }
KafkaDeleteGroupsResponseDeletableGroupResult >> errorMessage: anObject [

	errorMessage := anObject
]

{ #category : 'accessing' }
KafkaDeleteGroupsResponseDeletableGroupResult >> groupId [
	"The group id."

	^ groupId
]

{ #category : 'accessing' }
KafkaDeleteGroupsResponseDeletableGroupResult >> groupId: anObject [

	groupId := anObject
]

{ #category : 'initialization' }
KafkaDeleteGroupsResponseDeletableGroupResult >> initialize [

	super initialize.
	groupId := ''.
	errorCode := 0
]

{ #category : 'reading' }
KafkaDeleteGroupsResponseDeletableGroupResult >> readFrom: aReader version: version [

	groupId := aReader string.
	errorCode := aReader int16.
	version >= 3 ifTrue: [ errorMessage := aReader nullableString ].
	self readTagsFrom: aReader version: version
]

{ #category : 'writing' }
KafkaDeleteGroupsResponseDeletableGroupResult >> writeOn: aWriter version: version [

	aWriter string: groupId.
	aWriter int16: errorCode.
	version >= 3 ifTrue: [ aWriter nullableString: errorMessage ].
	self writeTagsOn: aWriter version: version
]
