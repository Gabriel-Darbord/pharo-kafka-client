"
I am the message OffsetFetchRequest of Apache Kafka, in the versions 1-10.

```
bytes := KafkaOffsetFetchRequest new bytesInVersion: 10.
KafkaOffsetFetchRequest fromBytes: bytes version: 10
```

KafkaCodeGenerator wrote me from protocol/messages/OffsetFetchRequest.json. Do not change me by hand.
"
Class {
	#name : 'KafkaOffsetFetchRequest',
	#superclass : 'KafkaRequest',
	#instVars : [
		'groupId',
		'topics',
		'groups',
		'requireStable'
	],
	#category : 'Kafka-Messages-OffsetFetch',
	#package : 'Kafka-Messages',
	#tag : 'OffsetFetch'
}

{ #category : 'accessing' }
KafkaOffsetFetchRequest class >> apiKey [

	^ 9
]

{ #category : 'versions' }
KafkaOffsetFetchRequest class >> newestVersion [

	^ 10
]

{ #category : 'versions' }
KafkaOffsetFetchRequest class >> oldestFlexibleVersion [

	^ 6
]

{ #category : 'versions' }
KafkaOffsetFetchRequest class >> oldestVersion [

	^ 1
]

{ #category : 'accessing' }
KafkaOffsetFetchRequest class >> responseClass [

	^ KafkaOffsetFetchResponse
]

{ #category : 'accessing' }
KafkaOffsetFetchRequest >> groupId [
	"The group to fetch offsets for."

	^ groupId
]

{ #category : 'accessing' }
KafkaOffsetFetchRequest >> groupId: anObject [

	groupId := anObject
]

{ #category : 'accessing' }
KafkaOffsetFetchRequest >> groups [
	"Each group we would like to fetch offsets for."

	^ groups
]

{ #category : 'accessing' }
KafkaOffsetFetchRequest >> groups: anObject [

	groups := anObject
]

{ #category : 'initialization' }
KafkaOffsetFetchRequest >> initialize [

	super initialize.
	groupId := ''.
	topics := #(  ).
	groups := #(  ).
	requireStable := false
]

{ #category : 'reading' }
KafkaOffsetFetchRequest >> readFrom: aReader version: version [

	version <= 7 ifTrue: [ groupId := aReader string ].
	version <= 7 ifTrue: [ topics := aReader nullableArrayOf: [ KafkaOffsetFetchRequestTopic readFrom: aReader version: version ] ].
	(version >= 2 or: [ topics isNotNil ]) ifFalse: [ aReader missing: 'topics' ].
	version >= 8 ifTrue: [ groups := aReader arrayOf: [ KafkaOffsetFetchRequestGroup readFrom: aReader version: version ] ].
	version >= 7 ifTrue: [ requireStable := aReader boolean ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaOffsetFetchRequest >> requireStable [
	"Whether broker should hold on returning unstable offsets but set a retriable error code for the partitions."

	^ requireStable
]

{ #category : 'accessing' }
KafkaOffsetFetchRequest >> requireStable: anObject [

	requireStable := anObject
]

{ #category : 'accessing' }
KafkaOffsetFetchRequest >> topics [
	"Each topic we would like to fetch offsets for, or null to fetch offsets for all topics."

	^ topics
]

{ #category : 'accessing' }
KafkaOffsetFetchRequest >> topics: anObject [

	topics := anObject
]

{ #category : 'writing' }
KafkaOffsetFetchRequest >> writeOn: aWriter version: version [

	version <= 7
		ifTrue: [ aWriter string: groupId ]
		ifFalse: [ groupId = '' ifFalse: [ self refuse: 'groupId' version: version ] ].
	(version >= 2 or: [ topics isNotNil ]) ifFalse: [ self refuse: 'nil as topics' version: version ].
	version <= 7
		ifTrue: [ aWriter nullableArray: topics do: [ :each | each writeOn: aWriter version: version ] ]
		ifFalse: [ (topics isNotNil and: [ topics isEmpty ]) ifFalse: [ self refuse: 'topics' version: version ] ].
	version >= 8
		ifTrue: [ aWriter array: groups do: [ :each | each writeOn: aWriter version: version ] ]
		ifFalse: [ groups isEmpty ifFalse: [ self refuse: 'groups' version: version ] ].
	version >= 7
		ifTrue: [ aWriter boolean: requireStable ]
		ifFalse: [ requireStable ifTrue: [ self refuse: 'requireStable' version: version ] ].
	self writeTagsOn: aWriter version: version
]
