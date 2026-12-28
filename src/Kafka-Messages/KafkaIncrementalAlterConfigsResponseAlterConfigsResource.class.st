"
I am the part AlterConfigsResourceResponse of KafkaIncrementalAlterConfigsResponse. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/IncrementalAlterConfigsResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaIncrementalAlterConfigsResponseAlterConfigsResource',
	#superclass : 'KafkaStruct',
	#instVars : [
		'errorCode',
		'errorMessage',
		'resourceType',
		'resourceName'
	],
	#category : 'Kafka-Messages-IncrementalAlterConfigs',
	#package : 'Kafka-Messages',
	#tag : 'IncrementalAlterConfigs'
}

{ #category : 'accessing' }
KafkaIncrementalAlterConfigsResponseAlterConfigsResource >> errorCode [
	"The resource error code."

	^ errorCode
]

{ #category : 'accessing' }
KafkaIncrementalAlterConfigsResponseAlterConfigsResource >> errorCode: anObject [

	errorCode := anObject
]

{ #category : 'accessing' }
KafkaIncrementalAlterConfigsResponseAlterConfigsResource >> errorMessage [
	"The resource error message, or null if there was no error."

	^ errorMessage
]

{ #category : 'accessing' }
KafkaIncrementalAlterConfigsResponseAlterConfigsResource >> errorMessage: anObject [

	errorMessage := anObject
]

{ #category : 'initialization' }
KafkaIncrementalAlterConfigsResponseAlterConfigsResource >> initialize [

	super initialize.
	errorCode := 0.
	errorMessage := ''.
	resourceType := 0.
	resourceName := ''
]

{ #category : 'reading' }
KafkaIncrementalAlterConfigsResponseAlterConfigsResource >> readFrom: aReader version: version [

	errorCode := aReader int16.
	errorMessage := aReader nullableString.
	resourceType := aReader int8.
	resourceName := aReader string.
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaIncrementalAlterConfigsResponseAlterConfigsResource >> resourceName [
	"The resource name."

	^ resourceName
]

{ #category : 'accessing' }
KafkaIncrementalAlterConfigsResponseAlterConfigsResource >> resourceName: anObject [

	resourceName := anObject
]

{ #category : 'accessing' }
KafkaIncrementalAlterConfigsResponseAlterConfigsResource >> resourceType [
	"The resource type."

	^ resourceType
]

{ #category : 'accessing' }
KafkaIncrementalAlterConfigsResponseAlterConfigsResource >> resourceType: anObject [

	resourceType := anObject
]

{ #category : 'writing' }
KafkaIncrementalAlterConfigsResponseAlterConfigsResource >> writeOn: aWriter version: version [

	aWriter int16: errorCode.
	aWriter nullableString: errorMessage.
	aWriter int8: resourceType.
	aWriter string: resourceName.
	self writeTagsOn: aWriter version: version
]
