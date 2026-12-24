"
I am the message MetadataResponse of Apache Kafka, in the versions 0-13.

```
bytes := KafkaMetadataResponse new bytesInVersion: 13.
KafkaMetadataResponse fromBytes: bytes version: 13
```

KafkaCodeGenerator wrote me from protocol/messages/MetadataResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaMetadataResponse',
	#superclass : 'KafkaResponse',
	#instVars : [
		'throttleTimeMs',
		'brokers',
		'clusterId',
		'controllerId',
		'topics',
		'clusterAuthorizedOperations',
		'errorCode'
	],
	#category : 'Kafka-Messages-Metadata',
	#package : 'Kafka-Messages',
	#tag : 'Metadata'
}

{ #category : 'versions' }
KafkaMetadataResponse class >> newestVersion [

	^ 13
]

{ #category : 'versions' }
KafkaMetadataResponse class >> oldestFlexibleVersion [

	^ 9
]

{ #category : 'versions' }
KafkaMetadataResponse class >> oldestVersion [

	^ 0
]

{ #category : 'accessing' }
KafkaMetadataResponse >> brokers [
	"A list of brokers present in the cluster."

	^ brokers
]

{ #category : 'accessing' }
KafkaMetadataResponse >> brokers: anObject [

	brokers := anObject
]

{ #category : 'accessing' }
KafkaMetadataResponse >> clusterAuthorizedOperations [
	"32-bit bitfield to represent authorized operations for this cluster."

	^ clusterAuthorizedOperations
]

{ #category : 'accessing' }
KafkaMetadataResponse >> clusterAuthorizedOperations: anObject [

	clusterAuthorizedOperations := anObject
]

{ #category : 'accessing' }
KafkaMetadataResponse >> clusterId [
	"The cluster ID that responding broker belongs to."

	^ clusterId
]

{ #category : 'accessing' }
KafkaMetadataResponse >> clusterId: anObject [

	clusterId := anObject
]

{ #category : 'accessing' }
KafkaMetadataResponse >> controllerId [
	"The ID of the controller broker."

	^ controllerId
]

{ #category : 'accessing' }
KafkaMetadataResponse >> controllerId: anObject [

	controllerId := anObject
]

{ #category : 'accessing' }
KafkaMetadataResponse >> errorCode [
	"The top-level error code, or 0 if there was no error."

	^ errorCode
]

{ #category : 'accessing' }
KafkaMetadataResponse >> errorCode: anObject [

	errorCode := anObject
]

{ #category : 'initialization' }
KafkaMetadataResponse >> initialize [

	super initialize.
	throttleTimeMs := 0.
	brokers := #(  ).
	controllerId := -1.
	topics := #(  ).
	clusterAuthorizedOperations := -2147483648.
	errorCode := 0
]

{ #category : 'reading' }
KafkaMetadataResponse >> readFrom: aReader version: version [

	version >= 3 ifTrue: [ throttleTimeMs := aReader int32 ].
	brokers := aReader arrayOf: [ KafkaMetadataResponseBroker readFrom: aReader version: version ].
	version >= 2 ifTrue: [ clusterId := aReader nullableString ].
	version >= 1 ifTrue: [ controllerId := aReader int32 ].
	topics := aReader arrayOf: [ KafkaMetadataResponseTopic readFrom: aReader version: version ].
	(version between: 8 and: 10) ifTrue: [ clusterAuthorizedOperations := aReader int32 ].
	version >= 13 ifTrue: [ errorCode := aReader int16 ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaMetadataResponse >> throttleTimeMs [
	"The duration in milliseconds for which the request was throttled due to a quota violation, or zero if the request did not violate any quota."

	^ throttleTimeMs
]

{ #category : 'accessing' }
KafkaMetadataResponse >> throttleTimeMs: anObject [

	throttleTimeMs := anObject
]

{ #category : 'accessing' }
KafkaMetadataResponse >> topics [
	"Each topic in the response."

	^ topics
]

{ #category : 'accessing' }
KafkaMetadataResponse >> topics: anObject [

	topics := anObject
]

{ #category : 'writing' }
KafkaMetadataResponse >> writeOn: aWriter version: version [

	version >= 3 ifTrue: [ aWriter int32: throttleTimeMs ].
	aWriter array: brokers do: [ :each | each writeOn: aWriter version: version ].
	version >= 2 ifTrue: [ aWriter nullableString: clusterId ].
	version >= 1 ifTrue: [ aWriter int32: controllerId ].
	aWriter array: topics do: [ :each | each writeOn: aWriter version: version ].
	(version between: 8 and: 10)
		ifTrue: [ aWriter int32: clusterAuthorizedOperations ]
		ifFalse: [ clusterAuthorizedOperations = -2147483648 ifFalse: [ self refuse: 'clusterAuthorizedOperations' version: version ] ].
	version >= 13 ifTrue: [ aWriter int16: errorCode ].
	self writeTagsOn: aWriter version: version
]
