"
I am the message OffsetFetchResponse of Apache Kafka, in the versions 1-10.

```
bytes := KafkaOffsetFetchResponse new bytesInVersion: 10.
KafkaOffsetFetchResponse fromBytes: bytes version: 10
```

KafkaCodeGenerator wrote me from protocol/messages/OffsetFetchResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaOffsetFetchResponse',
	#superclass : 'KafkaResponse',
	#instVars : [
		'throttleTimeMs',
		'topics',
		'errorCode',
		'groups'
	],
	#category : 'Kafka-Messages-OffsetFetch',
	#package : 'Kafka-Messages',
	#tag : 'OffsetFetch'
}

{ #category : 'versions' }
KafkaOffsetFetchResponse class >> newestVersion [

	^ 10
]

{ #category : 'versions' }
KafkaOffsetFetchResponse class >> oldestFlexibleVersion [

	^ 6
]

{ #category : 'versions' }
KafkaOffsetFetchResponse class >> oldestVersion [

	^ 1
]

{ #category : 'accessing' }
KafkaOffsetFetchResponse >> errorCode [
	"The top-level error code, or 0 if there was no error."

	^ errorCode
]

{ #category : 'accessing' }
KafkaOffsetFetchResponse >> errorCode: anObject [

	errorCode := anObject
]

{ #category : 'accessing' }
KafkaOffsetFetchResponse >> groups [
	"The responses per group id."

	^ groups
]

{ #category : 'accessing' }
KafkaOffsetFetchResponse >> groups: anObject [

	groups := anObject
]

{ #category : 'initialization' }
KafkaOffsetFetchResponse >> initialize [

	super initialize.
	throttleTimeMs := 0.
	topics := #(  ).
	errorCode := 0.
	groups := #(  )
]

{ #category : 'reading' }
KafkaOffsetFetchResponse >> readFrom: aReader version: version [

	version >= 3 ifTrue: [ throttleTimeMs := aReader int32 ].
	version <= 7 ifTrue: [ topics := aReader arrayOf: [ KafkaOffsetFetchResponseTopic readFrom: aReader version: version ] ].
	(version between: 2 and: 7) ifTrue: [ errorCode := aReader int16 ].
	version >= 8 ifTrue: [ groups := aReader arrayOf: [ KafkaOffsetFetchResponseGroup readFrom: aReader version: version ] ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaOffsetFetchResponse >> throttleTimeMs [
	"The duration in milliseconds for which the request was throttled due to a quota violation, or zero if the request did not violate any quota."

	^ throttleTimeMs
]

{ #category : 'accessing' }
KafkaOffsetFetchResponse >> throttleTimeMs: anObject [

	throttleTimeMs := anObject
]

{ #category : 'accessing' }
KafkaOffsetFetchResponse >> topics [
	"The responses per topic."

	^ topics
]

{ #category : 'accessing' }
KafkaOffsetFetchResponse >> topics: anObject [

	topics := anObject
]

{ #category : 'writing' }
KafkaOffsetFetchResponse >> writeOn: aWriter version: version [

	version >= 3 ifTrue: [ aWriter int32: throttleTimeMs ].
	version <= 7
		ifTrue: [ aWriter array: topics do: [ :each | each writeOn: aWriter version: version ] ]
		ifFalse: [ topics isEmpty ifFalse: [ self refuse: 'topics' version: version ] ].
	(version between: 2 and: 7) ifTrue: [ aWriter int16: errorCode ].
	version >= 8
		ifTrue: [ aWriter array: groups do: [ :each | each writeOn: aWriter version: version ] ]
		ifFalse: [ groups isEmpty ifFalse: [ self refuse: 'groups' version: version ] ].
	self writeTagsOn: aWriter version: version
]
