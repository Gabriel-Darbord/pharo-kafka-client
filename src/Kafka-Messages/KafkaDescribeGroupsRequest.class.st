"
I am the message DescribeGroupsRequest of Apache Kafka, in the versions 0-6.

```
bytes := KafkaDescribeGroupsRequest new bytesInVersion: 6.
KafkaDescribeGroupsRequest fromBytes: bytes version: 6
```

KafkaCodeGenerator wrote me from protocol/messages/DescribeGroupsRequest.json. Do not change me by hand.
"
Class {
	#name : 'KafkaDescribeGroupsRequest',
	#superclass : 'KafkaRequest',
	#instVars : [
		'groups',
		'includeAuthorizedOperations'
	],
	#category : 'Kafka-Messages-DescribeGroups',
	#package : 'Kafka-Messages',
	#tag : 'DescribeGroups'
}

{ #category : 'accessing' }
KafkaDescribeGroupsRequest class >> apiKey [

	^ 15
]

{ #category : 'versions' }
KafkaDescribeGroupsRequest class >> newestVersion [

	^ 6
]

{ #category : 'versions' }
KafkaDescribeGroupsRequest class >> oldestFlexibleVersion [

	^ 5
]

{ #category : 'versions' }
KafkaDescribeGroupsRequest class >> oldestVersion [

	^ 0
]

{ #category : 'accessing' }
KafkaDescribeGroupsRequest class >> responseClass [

	^ KafkaDescribeGroupsResponse
]

{ #category : 'accessing' }
KafkaDescribeGroupsRequest >> groups [
	"The names of the groups to describe."

	^ groups
]

{ #category : 'accessing' }
KafkaDescribeGroupsRequest >> groups: anObject [

	groups := anObject
]

{ #category : 'accessing' }
KafkaDescribeGroupsRequest >> includeAuthorizedOperations [
	"Whether to include authorized operations."

	^ includeAuthorizedOperations
]

{ #category : 'accessing' }
KafkaDescribeGroupsRequest >> includeAuthorizedOperations: anObject [

	includeAuthorizedOperations := anObject
]

{ #category : 'initialization' }
KafkaDescribeGroupsRequest >> initialize [

	super initialize.
	groups := #(  ).
	includeAuthorizedOperations := false
]

{ #category : 'reading' }
KafkaDescribeGroupsRequest >> readFrom: aReader version: version [

	groups := aReader arrayOf: [ aReader string ].
	version >= 3 ifTrue: [ includeAuthorizedOperations := aReader boolean ].
	self readTagsFrom: aReader version: version
]

{ #category : 'writing' }
KafkaDescribeGroupsRequest >> writeOn: aWriter version: version [

	aWriter array: groups do: [ :each | aWriter string: each ].
	version >= 3
		ifTrue: [ aWriter boolean: includeAuthorizedOperations ]
		ifFalse: [ includeAuthorizedOperations ifTrue: [ self refuse: 'includeAuthorizedOperations' version: version ] ].
	self writeTagsOn: aWriter version: version
]
