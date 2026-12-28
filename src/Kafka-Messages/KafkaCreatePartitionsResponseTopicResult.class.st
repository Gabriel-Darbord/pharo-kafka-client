"
I am the part CreatePartitionsTopicResult of KafkaCreatePartitionsResponse. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/CreatePartitionsResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaCreatePartitionsResponseTopicResult',
	#superclass : 'KafkaStruct',
	#instVars : [
		'name',
		'errorCode',
		'errorMessage'
	],
	#category : 'Kafka-Messages-CreatePartitions',
	#package : 'Kafka-Messages',
	#tag : 'CreatePartitions'
}

{ #category : 'accessing' }
KafkaCreatePartitionsResponseTopicResult >> errorCode [
	"The result error, or zero if there was no error."

	^ errorCode
]

{ #category : 'accessing' }
KafkaCreatePartitionsResponseTopicResult >> errorCode: anObject [

	errorCode := anObject
]

{ #category : 'accessing' }
KafkaCreatePartitionsResponseTopicResult >> errorMessage [
	"The result message, or null if there was no error."

	^ errorMessage
]

{ #category : 'accessing' }
KafkaCreatePartitionsResponseTopicResult >> errorMessage: anObject [

	errorMessage := anObject
]

{ #category : 'initialization' }
KafkaCreatePartitionsResponseTopicResult >> initialize [

	super initialize.
	name := ''.
	errorCode := 0
]

{ #category : 'accessing' }
KafkaCreatePartitionsResponseTopicResult >> name [
	"The topic name."

	^ name
]

{ #category : 'accessing' }
KafkaCreatePartitionsResponseTopicResult >> name: anObject [

	name := anObject
]

{ #category : 'reading' }
KafkaCreatePartitionsResponseTopicResult >> readFrom: aReader version: version [

	name := aReader string.
	errorCode := aReader int16.
	errorMessage := aReader nullableString.
	self readTagsFrom: aReader version: version
]

{ #category : 'writing' }
KafkaCreatePartitionsResponseTopicResult >> writeOn: aWriter version: version [

	aWriter string: name.
	aWriter int16: errorCode.
	aWriter nullableString: errorMessage.
	self writeTagsOn: aWriter version: version
]
