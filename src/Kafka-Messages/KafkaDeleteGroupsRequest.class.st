"
I am the message DeleteGroupsRequest of Apache Kafka, in the versions 0-3.

```
bytes := KafkaDeleteGroupsRequest new bytesInVersion: 3.
KafkaDeleteGroupsRequest fromBytes: bytes version: 3
```

KafkaCodeGenerator wrote me from protocol/messages/DeleteGroupsRequest.json. Do not change me by hand.
"
Class {
	#name : 'KafkaDeleteGroupsRequest',
	#superclass : 'KafkaRequest',
	#instVars : [
		'groupsNames'
	],
	#category : 'Kafka-Messages-DeleteGroups',
	#package : 'Kafka-Messages',
	#tag : 'DeleteGroups'
}

{ #category : 'accessing' }
KafkaDeleteGroupsRequest class >> apiKey [

	^ 42
]

{ #category : 'versions' }
KafkaDeleteGroupsRequest class >> newestVersion [

	^ 3
]

{ #category : 'versions' }
KafkaDeleteGroupsRequest class >> oldestFlexibleVersion [

	^ 2
]

{ #category : 'versions' }
KafkaDeleteGroupsRequest class >> oldestVersion [

	^ 0
]

{ #category : 'accessing' }
KafkaDeleteGroupsRequest class >> responseClass [

	^ KafkaDeleteGroupsResponse
]

{ #category : 'accessing' }
KafkaDeleteGroupsRequest >> groupsNames [
	"The group names to delete."

	^ groupsNames
]

{ #category : 'accessing' }
KafkaDeleteGroupsRequest >> groupsNames: anObject [

	groupsNames := anObject
]

{ #category : 'initialization' }
KafkaDeleteGroupsRequest >> initialize [

	super initialize.
	groupsNames := #(  )
]

{ #category : 'reading' }
KafkaDeleteGroupsRequest >> readFrom: aReader version: version [

	groupsNames := aReader arrayOf: [ aReader string ].
	self readTagsFrom: aReader version: version
]

{ #category : 'writing' }
KafkaDeleteGroupsRequest >> writeOn: aWriter version: version [

	aWriter array: groupsNames do: [ :each | aWriter string: each ].
	self writeTagsOn: aWriter version: version
]
