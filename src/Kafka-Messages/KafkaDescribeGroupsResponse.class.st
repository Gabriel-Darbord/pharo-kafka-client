"
I am the message DescribeGroupsResponse of Apache Kafka, in the versions 0-6.

```
bytes := KafkaDescribeGroupsResponse new bytesInVersion: 6.
KafkaDescribeGroupsResponse fromBytes: bytes version: 6
```

KafkaCodeGenerator wrote me from protocol/messages/DescribeGroupsResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaDescribeGroupsResponse',
	#superclass : 'KafkaResponse',
	#instVars : [
		'throttleTimeMs',
		'groups'
	],
	#category : 'Kafka-Messages-DescribeGroups',
	#package : 'Kafka-Messages',
	#tag : 'DescribeGroups'
}

{ #category : 'versions' }
KafkaDescribeGroupsResponse class >> newestVersion [

	^ 6
]

{ #category : 'versions' }
KafkaDescribeGroupsResponse class >> oldestFlexibleVersion [

	^ 5
]

{ #category : 'versions' }
KafkaDescribeGroupsResponse class >> oldestVersion [

	^ 0
]

{ #category : 'accessing' }
KafkaDescribeGroupsResponse >> groups [
	"Each described group."

	^ groups
]

{ #category : 'accessing' }
KafkaDescribeGroupsResponse >> groups: anObject [

	groups := anObject
]

{ #category : 'initialization' }
KafkaDescribeGroupsResponse >> initialize [

	super initialize.
	throttleTimeMs := 0.
	groups := #(  )
]

{ #category : 'reading' }
KafkaDescribeGroupsResponse >> readFrom: aReader version: version [

	version >= 1 ifTrue: [ throttleTimeMs := aReader int32 ].
	groups := aReader arrayOf: [ KafkaDescribeGroupsResponseDescribedGroup readFrom: aReader version: version ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaDescribeGroupsResponse >> throttleTimeMs [
	"The duration in milliseconds for which the request was throttled due to a quota violation, or zero if the request did not violate any quota."

	^ throttleTimeMs
]

{ #category : 'accessing' }
KafkaDescribeGroupsResponse >> throttleTimeMs: anObject [

	throttleTimeMs := anObject
]

{ #category : 'writing' }
KafkaDescribeGroupsResponse >> writeOn: aWriter version: version [

	version >= 1 ifTrue: [ aWriter int32: throttleTimeMs ].
	aWriter array: groups do: [ :each | each writeOn: aWriter version: version ].
	self writeTagsOn: aWriter version: version
]
