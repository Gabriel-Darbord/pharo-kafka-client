"
I am the message ApiVersionsResponse of Apache Kafka, in the versions 0-5.

```
bytes := KafkaApiVersionsResponse new bytesInVersion: 5.
KafkaApiVersionsResponse fromBytes: bytes version: 5
```

KafkaCodeGenerator wrote me from protocol/messages/ApiVersionsResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaApiVersionsResponse',
	#superclass : 'KafkaResponse',
	#instVars : [
		'errorCode',
		'apiKeys',
		'throttleTimeMs',
		'supportedFeatures',
		'finalizedFeaturesEpoch',
		'finalizedFeatures',
		'zkMigrationReady'
	],
	#category : 'Kafka-Messages-ApiVersions',
	#package : 'Kafka-Messages',
	#tag : 'ApiVersions'
}

{ #category : 'versions' }
KafkaApiVersionsResponse class >> newestVersion [

	^ 5
]

{ #category : 'versions' }
KafkaApiVersionsResponse class >> oldestFlexibleVersion [

	^ 3
]

{ #category : 'versions' }
KafkaApiVersionsResponse class >> oldestVersion [

	^ 0
]

{ #category : 'accessing' }
KafkaApiVersionsResponse >> apiKeys [
	"The APIs supported by the broker."

	^ apiKeys
]

{ #category : 'accessing' }
KafkaApiVersionsResponse >> apiKeys: anObject [

	apiKeys := anObject
]

{ #category : 'accessing' }
KafkaApiVersionsResponse >> errorCode [
	"The top-level error code."

	^ errorCode
]

{ #category : 'accessing' }
KafkaApiVersionsResponse >> errorCode: anObject [

	errorCode := anObject
]

{ #category : 'accessing' }
KafkaApiVersionsResponse >> finalizedFeatures [
	"List of cluster-wide finalized features. The information is valid only if FinalizedFeaturesEpoch >= 0."

	^ finalizedFeatures
]

{ #category : 'accessing' }
KafkaApiVersionsResponse >> finalizedFeatures: anObject [

	finalizedFeatures := anObject
]

{ #category : 'accessing' }
KafkaApiVersionsResponse >> finalizedFeaturesEpoch [
	"The monotonically increasing epoch for the finalized features information. Valid values are >= 0. A value of -1 is special and represents unknown epoch."

	^ finalizedFeaturesEpoch
]

{ #category : 'accessing' }
KafkaApiVersionsResponse >> finalizedFeaturesEpoch: anObject [

	finalizedFeaturesEpoch := anObject
]

{ #category : 'initialization' }
KafkaApiVersionsResponse >> initialize [

	super initialize.
	errorCode := 0.
	apiKeys := #(  ).
	throttleTimeMs := 0.
	supportedFeatures := #(  ).
	finalizedFeaturesEpoch := -1.
	finalizedFeatures := #(  ).
	zkMigrationReady := false
]

{ #category : 'reading' }
KafkaApiVersionsResponse >> readFrom: aReader version: version [

	errorCode := aReader int16.
	apiKeys := aReader arrayOf: [ KafkaApiVersionsResponseApiVersion readFrom: aReader version: version ].
	version >= 1 ifTrue: [ throttleTimeMs := aReader int32 ].
	self readTagsFrom: aReader version: version
]

{ #category : 'reading' }
KafkaApiVersionsResponse >> readTag: tag from: aReader version: version [

	(tag = 0 and: [ version >= 3 ]) ifTrue: [
		supportedFeatures := aReader arrayOf: [ KafkaApiVersionsResponseSupportedFeatureKey readFrom: aReader version: version ].
		^ true ].
	(tag = 1 and: [ version >= 3 ]) ifTrue: [
		finalizedFeaturesEpoch := aReader int64.
		^ true ].
	(tag = 2 and: [ version >= 3 ]) ifTrue: [
		finalizedFeatures := aReader arrayOf: [ KafkaApiVersionsResponseFinalizedFeatureKey readFrom: aReader version: version ].
		^ true ].
	(tag = 3 and: [ version >= 3 ]) ifTrue: [
		zkMigrationReady := aReader boolean.
		^ true ].
	^ false
]

{ #category : 'accessing' }
KafkaApiVersionsResponse >> supportedFeatures [
	"Features supported by the broker. Note: in v0-v3, features with MinSupportedVersion = 0 are omitted."

	^ supportedFeatures
]

{ #category : 'accessing' }
KafkaApiVersionsResponse >> supportedFeatures: anObject [

	supportedFeatures := anObject
]

{ #category : 'accessing' }
KafkaApiVersionsResponse >> throttleTimeMs [
	"The duration in milliseconds for which the request was throttled due to a quota violation, or zero if the request did not violate any quota."

	^ throttleTimeMs
]

{ #category : 'accessing' }
KafkaApiVersionsResponse >> throttleTimeMs: anObject [

	throttleTimeMs := anObject
]

{ #category : 'writing' }
KafkaApiVersionsResponse >> writeOn: aWriter version: version [

	aWriter int16: errorCode.
	aWriter array: apiKeys do: [ :each | each writeOn: aWriter version: version ].
	version >= 1 ifTrue: [ aWriter int32: throttleTimeMs ].
	self writeTagsOn: aWriter version: version
]

{ #category : 'writing' }
KafkaApiVersionsResponse >> writeTagsInto: fields version: version [

	version >= 3 ifTrue: [ supportedFeatures isEmpty ifFalse: [ self tag: 0 into: fields with: [ :writer | writer array: supportedFeatures do: [ :each | each writeOn: writer version: version ] ] ] ].
	version >= 3 ifTrue: [ finalizedFeaturesEpoch = -1 ifFalse: [ self tag: 1 into: fields with: [ :writer | writer int64: finalizedFeaturesEpoch ] ] ].
	version >= 3 ifTrue: [ finalizedFeatures isEmpty ifFalse: [ self tag: 2 into: fields with: [ :writer | writer array: finalizedFeatures do: [ :each | each writeOn: writer version: version ] ] ] ].
	version >= 3 ifTrue: [ zkMigrationReady ifTrue: [ self tag: 3 into: fields with: [ :writer | writer boolean: zkMigrationReady ] ] ]
]

{ #category : 'accessing' }
KafkaApiVersionsResponse >> zkMigrationReady [
	"Set by a KRaft controller if the required configurations for ZK migration are present."

	^ zkMigrationReady
]

{ #category : 'accessing' }
KafkaApiVersionsResponse >> zkMigrationReady: anObject [

	zkMigrationReady := anObject
]
