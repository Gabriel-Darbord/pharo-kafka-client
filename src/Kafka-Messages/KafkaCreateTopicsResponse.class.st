"
I am the message CreateTopicsResponse of Apache Kafka, in the versions 2-7.

```
bytes := KafkaCreateTopicsResponse new bytesInVersion: 7.
KafkaCreateTopicsResponse fromBytes: bytes version: 7
```

KafkaCodeGenerator wrote me from protocol/messages/CreateTopicsResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaCreateTopicsResponse',
	#superclass : 'KafkaResponse',
	#instVars : [
		'throttleTimeMs',
		'topics'
	],
	#category : 'Kafka-Messages-CreateTopics',
	#package : 'Kafka-Messages',
	#tag : 'CreateTopics'
}

{ #category : 'versions' }
KafkaCreateTopicsResponse class >> newestVersion [

	^ 7
]

{ #category : 'versions' }
KafkaCreateTopicsResponse class >> oldestFlexibleVersion [

	^ 5
]

{ #category : 'versions' }
KafkaCreateTopicsResponse class >> oldestVersion [

	^ 2
]

{ #category : 'initialization' }
KafkaCreateTopicsResponse >> initialize [

	super initialize.
	throttleTimeMs := 0.
	topics := #(  )
]

{ #category : 'reading' }
KafkaCreateTopicsResponse >> readFrom: aReader version: version [

	throttleTimeMs := aReader int32.
	topics := aReader arrayOf: [ KafkaCreateTopicsResponseCreatableTopicResult readFrom: aReader version: version ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaCreateTopicsResponse >> throttleTimeMs [
	"The duration in milliseconds for which the request was throttled due to a quota violation, or zero if the request did not violate any quota."

	^ throttleTimeMs
]

{ #category : 'accessing' }
KafkaCreateTopicsResponse >> throttleTimeMs: anObject [

	throttleTimeMs := anObject
]

{ #category : 'accessing' }
KafkaCreateTopicsResponse >> topics [
	"Results for each topic we tried to create."

	^ topics
]

{ #category : 'accessing' }
KafkaCreateTopicsResponse >> topics: anObject [

	topics := anObject
]

{ #category : 'writing' }
KafkaCreateTopicsResponse >> writeOn: aWriter version: version [

	aWriter int32: throttleTimeMs.
	aWriter array: topics do: [ :each | each writeOn: aWriter version: version ].
	self writeTagsOn: aWriter version: version
]
