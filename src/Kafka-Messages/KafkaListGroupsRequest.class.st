"
I am the message ListGroupsRequest of Apache Kafka, in the versions 0-5.

```
bytes := KafkaListGroupsRequest new bytesInVersion: 5.
KafkaListGroupsRequest fromBytes: bytes version: 5
```

KafkaCodeGenerator wrote me from protocol/messages/ListGroupsRequest.json. Do not change me by hand.
"
Class {
	#name : 'KafkaListGroupsRequest',
	#superclass : 'KafkaRequest',
	#instVars : [
		'statesFilter',
		'typesFilter'
	],
	#category : 'Kafka-Messages-ListGroups',
	#package : 'Kafka-Messages',
	#tag : 'ListGroups'
}

{ #category : 'accessing' }
KafkaListGroupsRequest class >> apiKey [

	^ 16
]

{ #category : 'versions' }
KafkaListGroupsRequest class >> newestVersion [

	^ 5
]

{ #category : 'versions' }
KafkaListGroupsRequest class >> oldestFlexibleVersion [

	^ 3
]

{ #category : 'versions' }
KafkaListGroupsRequest class >> oldestVersion [

	^ 0
]

{ #category : 'accessing' }
KafkaListGroupsRequest class >> responseClass [

	^ KafkaListGroupsResponse
]

{ #category : 'initialization' }
KafkaListGroupsRequest >> initialize [

	super initialize.
	statesFilter := #(  ).
	typesFilter := #(  )
]

{ #category : 'reading' }
KafkaListGroupsRequest >> readFrom: aReader version: version [

	version >= 4 ifTrue: [ statesFilter := aReader arrayOf: [ aReader string ] ].
	version >= 5 ifTrue: [ typesFilter := aReader arrayOf: [ aReader string ] ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaListGroupsRequest >> statesFilter [
	"The states of the groups we want to list. If empty, all groups are returned with their state."

	^ statesFilter
]

{ #category : 'accessing' }
KafkaListGroupsRequest >> statesFilter: anObject [

	statesFilter := anObject
]

{ #category : 'accessing' }
KafkaListGroupsRequest >> typesFilter [
	"The types of the groups we want to list. If empty, all groups are returned with their type."

	^ typesFilter
]

{ #category : 'accessing' }
KafkaListGroupsRequest >> typesFilter: anObject [

	typesFilter := anObject
]

{ #category : 'writing' }
KafkaListGroupsRequest >> writeOn: aWriter version: version [

	version >= 4
		ifTrue: [ aWriter array: statesFilter do: [ :each | aWriter string: each ] ]
		ifFalse: [ statesFilter isEmpty ifFalse: [ self refuse: 'statesFilter' version: version ] ].
	version >= 5
		ifTrue: [ aWriter array: typesFilter do: [ :each | aWriter string: each ] ]
		ifFalse: [ typesFilter isEmpty ifFalse: [ self refuse: 'typesFilter' version: version ] ].
	self writeTagsOn: aWriter version: version
]
