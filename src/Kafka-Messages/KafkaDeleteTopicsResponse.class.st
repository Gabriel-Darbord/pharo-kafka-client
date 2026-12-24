"
I am the message DeleteTopicsResponse of Apache Kafka, in the versions 1-6.

```
bytes := KafkaDeleteTopicsResponse new bytesInVersion: 6.
KafkaDeleteTopicsResponse fromBytes: bytes version: 6
```

KafkaCodeGenerator wrote me from protocol/messages/DeleteTopicsResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaDeleteTopicsResponse',
	#superclass : 'KafkaResponse',
	#instVars : [
		'throttleTimeMs',
		'responses'
	],
	#category : 'Kafka-Messages-DeleteTopics',
	#package : 'Kafka-Messages',
	#tag : 'DeleteTopics'
}

{ #category : 'versions' }
KafkaDeleteTopicsResponse class >> newestVersion [

	^ 6
]

{ #category : 'versions' }
KafkaDeleteTopicsResponse class >> oldestFlexibleVersion [

	^ 4
]

{ #category : 'versions' }
KafkaDeleteTopicsResponse class >> oldestVersion [

	^ 1
]

{ #category : 'initialization' }
KafkaDeleteTopicsResponse >> initialize [

	super initialize.
	throttleTimeMs := 0.
	responses := #(  )
]

{ #category : 'reading' }
KafkaDeleteTopicsResponse >> readFrom: aReader version: version [

	throttleTimeMs := aReader int32.
	responses := aReader arrayOf: [ KafkaDeleteTopicsResponseDeletableTopicResult readFrom: aReader version: version ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaDeleteTopicsResponse >> responses [
	"The results for each topic we tried to delete."

	^ responses
]

{ #category : 'accessing' }
KafkaDeleteTopicsResponse >> responses: anObject [

	responses := anObject
]

{ #category : 'accessing' }
KafkaDeleteTopicsResponse >> throttleTimeMs [
	"The duration in milliseconds for which the request was throttled due to a quota violation, or zero if the request did not violate any quota."

	^ throttleTimeMs
]

{ #category : 'accessing' }
KafkaDeleteTopicsResponse >> throttleTimeMs: anObject [

	throttleTimeMs := anObject
]

{ #category : 'writing' }
KafkaDeleteTopicsResponse >> writeOn: aWriter version: version [

	aWriter int32: throttleTimeMs.
	aWriter array: responses do: [ :each | each writeOn: aWriter version: version ].
	self writeTagsOn: aWriter version: version
]
