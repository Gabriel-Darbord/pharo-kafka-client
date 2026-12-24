"
I am the part ApiVersion of KafkaApiVersionsResponse. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/ApiVersionsResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaApiVersionsResponseApiVersion',
	#superclass : 'KafkaStruct',
	#instVars : [
		'apiKey',
		'minVersion',
		'maxVersion'
	],
	#category : 'Kafka-Messages-ApiVersions',
	#package : 'Kafka-Messages',
	#tag : 'ApiVersions'
}

{ #category : 'accessing' }
KafkaApiVersionsResponseApiVersion >> apiKey [
	"The API index."

	^ apiKey
]

{ #category : 'accessing' }
KafkaApiVersionsResponseApiVersion >> apiKey: anObject [

	apiKey := anObject
]

{ #category : 'initialization' }
KafkaApiVersionsResponseApiVersion >> initialize [

	super initialize.
	apiKey := 0.
	minVersion := 0.
	maxVersion := 0
]

{ #category : 'accessing' }
KafkaApiVersionsResponseApiVersion >> maxVersion [
	"The maximum supported version, inclusive."

	^ maxVersion
]

{ #category : 'accessing' }
KafkaApiVersionsResponseApiVersion >> maxVersion: anObject [

	maxVersion := anObject
]

{ #category : 'accessing' }
KafkaApiVersionsResponseApiVersion >> minVersion [
	"The minimum supported version, inclusive."

	^ minVersion
]

{ #category : 'accessing' }
KafkaApiVersionsResponseApiVersion >> minVersion: anObject [

	minVersion := anObject
]

{ #category : 'reading' }
KafkaApiVersionsResponseApiVersion >> readFrom: aReader version: version [

	apiKey := aReader int16.
	minVersion := aReader int16.
	maxVersion := aReader int16.
	self readTagsFrom: aReader version: version
]

{ #category : 'writing' }
KafkaApiVersionsResponseApiVersion >> writeOn: aWriter version: version [

	aWriter int16: apiKey.
	aWriter int16: minVersion.
	aWriter int16: maxVersion.
	self writeTagsOn: aWriter version: version
]
