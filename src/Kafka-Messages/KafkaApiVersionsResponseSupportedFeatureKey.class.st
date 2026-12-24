"
I am the part SupportedFeatureKey of KafkaApiVersionsResponse. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/ApiVersionsResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaApiVersionsResponseSupportedFeatureKey',
	#superclass : 'KafkaStruct',
	#instVars : [
		'name',
		'minVersion',
		'maxVersion'
	],
	#category : 'Kafka-Messages-ApiVersions',
	#package : 'Kafka-Messages',
	#tag : 'ApiVersions'
}

{ #category : 'initialization' }
KafkaApiVersionsResponseSupportedFeatureKey >> initialize [

	super initialize.
	name := ''.
	minVersion := 0.
	maxVersion := 0
]

{ #category : 'accessing' }
KafkaApiVersionsResponseSupportedFeatureKey >> maxVersion [
	"The maximum supported version for the feature."

	^ maxVersion
]

{ #category : 'accessing' }
KafkaApiVersionsResponseSupportedFeatureKey >> maxVersion: anObject [

	maxVersion := anObject
]

{ #category : 'accessing' }
KafkaApiVersionsResponseSupportedFeatureKey >> minVersion [
	"The minimum supported version for the feature."

	^ minVersion
]

{ #category : 'accessing' }
KafkaApiVersionsResponseSupportedFeatureKey >> minVersion: anObject [

	minVersion := anObject
]

{ #category : 'accessing' }
KafkaApiVersionsResponseSupportedFeatureKey >> name [
	"The name of the feature."

	^ name
]

{ #category : 'accessing' }
KafkaApiVersionsResponseSupportedFeatureKey >> name: anObject [

	name := anObject
]

{ #category : 'reading' }
KafkaApiVersionsResponseSupportedFeatureKey >> readFrom: aReader version: version [

	name := aReader string.
	minVersion := aReader int16.
	maxVersion := aReader int16.
	self readTagsFrom: aReader version: version
]

{ #category : 'writing' }
KafkaApiVersionsResponseSupportedFeatureKey >> writeOn: aWriter version: version [

	aWriter string: name.
	aWriter int16: minVersion.
	aWriter int16: maxVersion.
	self writeTagsOn: aWriter version: version
]
