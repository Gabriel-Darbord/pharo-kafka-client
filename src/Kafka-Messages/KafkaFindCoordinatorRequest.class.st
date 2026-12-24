"
I am the message FindCoordinatorRequest of Apache Kafka, in the versions 0-6.

```
bytes := KafkaFindCoordinatorRequest new bytesInVersion: 6.
KafkaFindCoordinatorRequest fromBytes: bytes version: 6
```

KafkaCodeGenerator wrote me from protocol/messages/FindCoordinatorRequest.json. Do not change me by hand.
"
Class {
	#name : 'KafkaFindCoordinatorRequest',
	#superclass : 'KafkaRequest',
	#instVars : [
		'key',
		'keyType',
		'coordinatorKeys'
	],
	#category : 'Kafka-Messages-FindCoordinator',
	#package : 'Kafka-Messages',
	#tag : 'FindCoordinator'
}

{ #category : 'accessing' }
KafkaFindCoordinatorRequest class >> apiKey [

	^ 10
]

{ #category : 'versions' }
KafkaFindCoordinatorRequest class >> newestVersion [

	^ 6
]

{ #category : 'versions' }
KafkaFindCoordinatorRequest class >> oldestFlexibleVersion [

	^ 3
]

{ #category : 'versions' }
KafkaFindCoordinatorRequest class >> oldestVersion [

	^ 0
]

{ #category : 'accessing' }
KafkaFindCoordinatorRequest class >> responseClass [

	^ KafkaFindCoordinatorResponse
]

{ #category : 'accessing' }
KafkaFindCoordinatorRequest >> coordinatorKeys [
	"The coordinator keys."

	^ coordinatorKeys
]

{ #category : 'accessing' }
KafkaFindCoordinatorRequest >> coordinatorKeys: anObject [

	coordinatorKeys := anObject
]

{ #category : 'initialization' }
KafkaFindCoordinatorRequest >> initialize [

	super initialize.
	key := ''.
	keyType := 0.
	coordinatorKeys := #(  )
]

{ #category : 'accessing' }
KafkaFindCoordinatorRequest >> key [
	"The coordinator key."

	^ key
]

{ #category : 'accessing' }
KafkaFindCoordinatorRequest >> key: anObject [

	key := anObject
]

{ #category : 'accessing' }
KafkaFindCoordinatorRequest >> keyType [
	"The coordinator key type. (group, transaction, share)."

	^ keyType
]

{ #category : 'accessing' }
KafkaFindCoordinatorRequest >> keyType: anObject [

	keyType := anObject
]

{ #category : 'reading' }
KafkaFindCoordinatorRequest >> readFrom: aReader version: version [

	version <= 3 ifTrue: [ key := aReader string ].
	version >= 1 ifTrue: [ keyType := aReader int8 ].
	version >= 4 ifTrue: [ coordinatorKeys := aReader arrayOf: [ aReader string ] ].
	self readTagsFrom: aReader version: version
]

{ #category : 'writing' }
KafkaFindCoordinatorRequest >> writeOn: aWriter version: version [

	version <= 3
		ifTrue: [ aWriter string: key ]
		ifFalse: [ key = '' ifFalse: [ self refuse: 'key' version: version ] ].
	version >= 1
		ifTrue: [ aWriter int8: keyType ]
		ifFalse: [ keyType = 0 ifFalse: [ self refuse: 'keyType' version: version ] ].
	version >= 4
		ifTrue: [ aWriter array: coordinatorKeys do: [ :each | aWriter string: each ] ]
		ifFalse: [ coordinatorKeys isEmpty ifFalse: [ self refuse: 'coordinatorKeys' version: version ] ].
	self writeTagsOn: aWriter version: version
]
