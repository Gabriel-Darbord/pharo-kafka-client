"
I am the message DeleteGroupsResponse of Apache Kafka, in the versions 0-3.

```
bytes := KafkaDeleteGroupsResponse new bytesInVersion: 3.
KafkaDeleteGroupsResponse fromBytes: bytes version: 3
```

KafkaCodeGenerator wrote me from protocol/messages/DeleteGroupsResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaDeleteGroupsResponse',
	#superclass : 'KafkaResponse',
	#instVars : [
		'throttleTimeMs',
		'results'
	],
	#category : 'Kafka-Messages-DeleteGroups',
	#package : 'Kafka-Messages',
	#tag : 'DeleteGroups'
}

{ #category : 'versions' }
KafkaDeleteGroupsResponse class >> newestVersion [

	^ 3
]

{ #category : 'versions' }
KafkaDeleteGroupsResponse class >> oldestFlexibleVersion [

	^ 2
]

{ #category : 'versions' }
KafkaDeleteGroupsResponse class >> oldestVersion [

	^ 0
]

{ #category : 'initialization' }
KafkaDeleteGroupsResponse >> initialize [

	super initialize.
	throttleTimeMs := 0.
	results := #(  )
]

{ #category : 'reading' }
KafkaDeleteGroupsResponse >> readFrom: aReader version: version [

	throttleTimeMs := aReader int32.
	results := aReader arrayOf: [ KafkaDeleteGroupsResponseDeletableGroupResult readFrom: aReader version: version ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaDeleteGroupsResponse >> results [
	"The deletion results."

	^ results
]

{ #category : 'accessing' }
KafkaDeleteGroupsResponse >> results: anObject [

	results := anObject
]

{ #category : 'accessing' }
KafkaDeleteGroupsResponse >> throttleTimeMs [
	"The duration in milliseconds for which the request was throttled due to a quota violation, or zero if the request did not violate any quota."

	^ throttleTimeMs
]

{ #category : 'accessing' }
KafkaDeleteGroupsResponse >> throttleTimeMs: anObject [

	throttleTimeMs := anObject
]

{ #category : 'writing' }
KafkaDeleteGroupsResponse >> writeOn: aWriter version: version [

	aWriter int32: throttleTimeMs.
	aWriter array: results do: [ :each | each writeOn: aWriter version: version ].
	self writeTagsOn: aWriter version: version
]
