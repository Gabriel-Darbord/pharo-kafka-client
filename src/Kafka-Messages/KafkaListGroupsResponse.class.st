"
I am the message ListGroupsResponse of Apache Kafka, in the versions 0-5.

```
bytes := KafkaListGroupsResponse new bytesInVersion: 5.
KafkaListGroupsResponse fromBytes: bytes version: 5
```

KafkaCodeGenerator wrote me from protocol/messages/ListGroupsResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaListGroupsResponse',
	#superclass : 'KafkaResponse',
	#instVars : [
		'throttleTimeMs',
		'errorCode',
		'groups'
	],
	#category : 'Kafka-Messages-ListGroups',
	#package : 'Kafka-Messages',
	#tag : 'ListGroups'
}

{ #category : 'versions' }
KafkaListGroupsResponse class >> newestVersion [

	^ 5
]

{ #category : 'versions' }
KafkaListGroupsResponse class >> oldestFlexibleVersion [

	^ 3
]

{ #category : 'versions' }
KafkaListGroupsResponse class >> oldestVersion [

	^ 0
]

{ #category : 'accessing' }
KafkaListGroupsResponse >> errorCode [
	"The error code, or 0 if there was no error."

	^ errorCode
]

{ #category : 'accessing' }
KafkaListGroupsResponse >> errorCode: anObject [

	errorCode := anObject
]

{ #category : 'accessing' }
KafkaListGroupsResponse >> groups [
	"Each group in the response."

	^ groups
]

{ #category : 'accessing' }
KafkaListGroupsResponse >> groups: anObject [

	groups := anObject
]

{ #category : 'initialization' }
KafkaListGroupsResponse >> initialize [

	super initialize.
	throttleTimeMs := 0.
	errorCode := 0.
	groups := #(  )
]

{ #category : 'reading' }
KafkaListGroupsResponse >> readFrom: aReader version: version [

	version >= 1 ifTrue: [ throttleTimeMs := aReader int32 ].
	errorCode := aReader int16.
	groups := aReader arrayOf: [ KafkaListGroupsResponseListedGroup readFrom: aReader version: version ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaListGroupsResponse >> throttleTimeMs [
	"The duration in milliseconds for which the request was throttled due to a quota violation, or zero if the request did not violate any quota."

	^ throttleTimeMs
]

{ #category : 'accessing' }
KafkaListGroupsResponse >> throttleTimeMs: anObject [

	throttleTimeMs := anObject
]

{ #category : 'writing' }
KafkaListGroupsResponse >> writeOn: aWriter version: version [

	version >= 1 ifTrue: [ aWriter int32: throttleTimeMs ].
	aWriter int16: errorCode.
	aWriter array: groups do: [ :each | each writeOn: aWriter version: version ].
	self writeTagsOn: aWriter version: version
]
