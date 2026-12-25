"
I am the message FindCoordinatorResponse of Apache Kafka, in the versions 0-6.

```
bytes := KafkaFindCoordinatorResponse new bytesInVersion: 6.
KafkaFindCoordinatorResponse fromBytes: bytes version: 6
```

KafkaCodeGenerator wrote me from protocol/messages/FindCoordinatorResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaFindCoordinatorResponse',
	#superclass : 'KafkaResponse',
	#instVars : [
		'throttleTimeMs',
		'errorCode',
		'errorMessage',
		'nodeId',
		'host',
		'port',
		'coordinators'
	],
	#category : 'Kafka-Messages-FindCoordinator',
	#package : 'Kafka-Messages',
	#tag : 'FindCoordinator'
}

{ #category : 'versions' }
KafkaFindCoordinatorResponse class >> newestVersion [

	^ 6
]

{ #category : 'versions' }
KafkaFindCoordinatorResponse class >> oldestFlexibleVersion [

	^ 3
]

{ #category : 'versions' }
KafkaFindCoordinatorResponse class >> oldestVersion [

	^ 0
]

{ #category : 'accessing' }
KafkaFindCoordinatorResponse >> coordinators [
	"Each coordinator result in the response."

	^ coordinators
]

{ #category : 'accessing' }
KafkaFindCoordinatorResponse >> coordinators: anObject [

	coordinators := anObject
]

{ #category : 'accessing' }
KafkaFindCoordinatorResponse >> errorCode [
	"The error code, or 0 if there was no error."

	^ errorCode
]

{ #category : 'accessing' }
KafkaFindCoordinatorResponse >> errorCode: anObject [

	errorCode := anObject
]

{ #category : 'accessing' }
KafkaFindCoordinatorResponse >> errorMessage [
	"The error message, or null if there was no error."

	^ errorMessage
]

{ #category : 'accessing' }
KafkaFindCoordinatorResponse >> errorMessage: anObject [

	errorMessage := anObject
]

{ #category : 'accessing' }
KafkaFindCoordinatorResponse >> host [
	"The host name."

	^ host
]

{ #category : 'accessing' }
KafkaFindCoordinatorResponse >> host: anObject [

	host := anObject
]

{ #category : 'initialization' }
KafkaFindCoordinatorResponse >> initialize [

	super initialize.
	throttleTimeMs := 0.
	errorCode := 0.
	errorMessage := ''.
	nodeId := 0.
	host := ''.
	port := 0.
	coordinators := #(  )
]

{ #category : 'accessing' }
KafkaFindCoordinatorResponse >> nodeId [
	"The node id."

	^ nodeId
]

{ #category : 'accessing' }
KafkaFindCoordinatorResponse >> nodeId: anObject [

	nodeId := anObject
]

{ #category : 'accessing' }
KafkaFindCoordinatorResponse >> port [
	"The port."

	^ port
]

{ #category : 'accessing' }
KafkaFindCoordinatorResponse >> port: anObject [

	port := anObject
]

{ #category : 'reading' }
KafkaFindCoordinatorResponse >> readFrom: aReader version: version [

	version >= 1 ifTrue: [ throttleTimeMs := aReader int32 ].
	version <= 3 ifTrue: [ errorCode := aReader int16 ].
	(version between: 1 and: 3) ifTrue: [ errorMessage := aReader nullableString ].
	version <= 3 ifTrue: [ nodeId := aReader int32 ].
	version <= 3 ifTrue: [ host := aReader string ].
	version <= 3 ifTrue: [ port := aReader int32 ].
	version >= 4 ifTrue: [ coordinators := aReader arrayOf: [ KafkaFindCoordinatorResponseCoordinator readFrom: aReader version: version ] ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaFindCoordinatorResponse >> throttleTimeMs [
	"The duration in milliseconds for which the request was throttled due to a quota violation, or zero if the request did not violate any quota."

	^ throttleTimeMs
]

{ #category : 'accessing' }
KafkaFindCoordinatorResponse >> throttleTimeMs: anObject [

	throttleTimeMs := anObject
]

{ #category : 'writing' }
KafkaFindCoordinatorResponse >> writeOn: aWriter version: version [

	version >= 1 ifTrue: [ aWriter int32: throttleTimeMs ].
	version <= 3
		ifTrue: [ aWriter int16: errorCode ]
		ifFalse: [ errorCode = 0 ifFalse: [ self refuse: 'errorCode' version: version ] ].
	(version between: 1 and: 3) ifTrue: [ aWriter nullableString: errorMessage ].
	version <= 3
		ifTrue: [ aWriter int32: nodeId ]
		ifFalse: [ nodeId = 0 ifFalse: [ self refuse: 'nodeId' version: version ] ].
	version <= 3
		ifTrue: [ aWriter string: host ]
		ifFalse: [ host = '' ifFalse: [ self refuse: 'host' version: version ] ].
	version <= 3
		ifTrue: [ aWriter int32: port ]
		ifFalse: [ port = 0 ifFalse: [ self refuse: 'port' version: version ] ].
	version >= 4
		ifTrue: [ aWriter array: coordinators do: [ :each | each writeOn: aWriter version: version ] ]
		ifFalse: [ coordinators isEmpty ifFalse: [ self refuse: 'coordinators' version: version ] ].
	self writeTagsOn: aWriter version: version
]
