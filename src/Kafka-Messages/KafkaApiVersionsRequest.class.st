"
I am the message ApiVersionsRequest of Apache Kafka, in the versions 0-5.

```
bytes := KafkaApiVersionsRequest new bytesInVersion: 5.
KafkaApiVersionsRequest fromBytes: bytes version: 5
```

KafkaCodeGenerator wrote me from protocol/messages/ApiVersionsRequest.json. Do not change me by hand.
"
Class {
	#name : 'KafkaApiVersionsRequest',
	#superclass : 'KafkaRequest',
	#instVars : [
		'clientSoftwareName',
		'clientSoftwareVersion',
		'clusterId',
		'nodeId'
	],
	#category : 'Kafka-Messages-ApiVersions',
	#package : 'Kafka-Messages',
	#tag : 'ApiVersions'
}

{ #category : 'accessing' }
KafkaApiVersionsRequest class >> apiKey [

	^ 18
]

{ #category : 'versions' }
KafkaApiVersionsRequest class >> newestVersion [

	^ 5
]

{ #category : 'versions' }
KafkaApiVersionsRequest class >> oldestFlexibleVersion [

	^ 3
]

{ #category : 'versions' }
KafkaApiVersionsRequest class >> oldestVersion [

	^ 0
]

{ #category : 'accessing' }
KafkaApiVersionsRequest class >> responseClass [

	^ KafkaApiVersionsResponse
]

{ #category : 'accessing' }
KafkaApiVersionsRequest >> clientSoftwareName [
	"The name of the client."

	^ clientSoftwareName
]

{ #category : 'accessing' }
KafkaApiVersionsRequest >> clientSoftwareName: anObject [

	clientSoftwareName := anObject
]

{ #category : 'accessing' }
KafkaApiVersionsRequest >> clientSoftwareVersion [
	"The version of the client."

	^ clientSoftwareVersion
]

{ #category : 'accessing' }
KafkaApiVersionsRequest >> clientSoftwareVersion: anObject [

	clientSoftwareVersion := anObject
]

{ #category : 'accessing' }
KafkaApiVersionsRequest >> clusterId [
	"The cluster ID the client intends to connect to. Provide both ClusterId and NodeId, if known."

	^ clusterId
]

{ #category : 'accessing' }
KafkaApiVersionsRequest >> clusterId: anObject [

	clusterId := anObject
]

{ #category : 'initialization' }
KafkaApiVersionsRequest >> initialize [

	super initialize.
	clientSoftwareName := ''.
	clientSoftwareVersion := ''.
	nodeId := -1
]

{ #category : 'accessing' }
KafkaApiVersionsRequest >> nodeId [
	"The node ID the client intends to connect to. Provide both ClusterId and NodeId, if known."

	^ nodeId
]

{ #category : 'accessing' }
KafkaApiVersionsRequest >> nodeId: anObject [

	nodeId := anObject
]

{ #category : 'reading' }
KafkaApiVersionsRequest >> readFrom: aReader version: version [

	version >= 3 ifTrue: [ clientSoftwareName := aReader string ].
	version >= 3 ifTrue: [ clientSoftwareVersion := aReader string ].
	version >= 5 ifTrue: [ clusterId := aReader nullableString ].
	version >= 5 ifTrue: [ nodeId := aReader int32 ].
	self readTagsFrom: aReader version: version
]

{ #category : 'writing' }
KafkaApiVersionsRequest >> writeOn: aWriter version: version [

	version >= 3 ifTrue: [ aWriter string: clientSoftwareName ].
	version >= 3 ifTrue: [ aWriter string: clientSoftwareVersion ].
	version >= 5 ifTrue: [ aWriter nullableString: clusterId ].
	version >= 5 ifTrue: [ aWriter int32: nodeId ].
	self writeTagsOn: aWriter version: version
]
