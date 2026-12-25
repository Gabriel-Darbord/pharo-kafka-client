"
I am the part FinalizedFeatureKey of KafkaApiVersionsResponse. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/ApiVersionsResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaApiVersionsResponseFinalizedFeatureKey',
	#superclass : 'KafkaStruct',
	#instVars : [
		'name',
		'maxVersionLevel',
		'minVersionLevel'
	],
	#category : 'Kafka-Messages-ApiVersions',
	#package : 'Kafka-Messages',
	#tag : 'ApiVersions'
}

{ #category : 'initialization' }
KafkaApiVersionsResponseFinalizedFeatureKey >> initialize [

	super initialize.
	name := ''.
	maxVersionLevel := 0.
	minVersionLevel := 0
]

{ #category : 'accessing' }
KafkaApiVersionsResponseFinalizedFeatureKey >> maxVersionLevel [
	"The cluster-wide finalized max version level for the feature."

	^ maxVersionLevel
]

{ #category : 'accessing' }
KafkaApiVersionsResponseFinalizedFeatureKey >> maxVersionLevel: anObject [

	maxVersionLevel := anObject
]

{ #category : 'accessing' }
KafkaApiVersionsResponseFinalizedFeatureKey >> minVersionLevel [
	"The cluster-wide finalized min version level for the feature."

	^ minVersionLevel
]

{ #category : 'accessing' }
KafkaApiVersionsResponseFinalizedFeatureKey >> minVersionLevel: anObject [

	minVersionLevel := anObject
]

{ #category : 'accessing' }
KafkaApiVersionsResponseFinalizedFeatureKey >> name [
	"The name of the feature."

	^ name
]

{ #category : 'accessing' }
KafkaApiVersionsResponseFinalizedFeatureKey >> name: anObject [

	name := anObject
]

{ #category : 'reading' }
KafkaApiVersionsResponseFinalizedFeatureKey >> readFrom: aReader version: version [

	name := aReader string.
	maxVersionLevel := aReader int16.
	minVersionLevel := aReader int16.
	self readTagsFrom: aReader version: version
]

{ #category : 'writing' }
KafkaApiVersionsResponseFinalizedFeatureKey >> writeOn: aWriter version: version [

	aWriter string: name.
	aWriter int16: maxVersionLevel.
	aWriter int16: minVersionLevel.
	self writeTagsOn: aWriter version: version
]
