"
I am the message ListOffsetsResponse of Apache Kafka, in the versions 1-11.

```
bytes := KafkaListOffsetsResponse new bytesInVersion: 11.
KafkaListOffsetsResponse fromBytes: bytes version: 11
```

KafkaCodeGenerator wrote me from protocol/messages/ListOffsetsResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaListOffsetsResponse',
	#superclass : 'KafkaResponse',
	#instVars : [
		'throttleTimeMs',
		'topics'
	],
	#category : 'Kafka-Messages-ListOffsets',
	#package : 'Kafka-Messages',
	#tag : 'ListOffsets'
}

{ #category : 'versions' }
KafkaListOffsetsResponse class >> newestVersion [

	^ 11
]

{ #category : 'versions' }
KafkaListOffsetsResponse class >> oldestFlexibleVersion [

	^ 6
]

{ #category : 'versions' }
KafkaListOffsetsResponse class >> oldestVersion [

	^ 1
]

{ #category : 'initialization' }
KafkaListOffsetsResponse >> initialize [

	super initialize.
	throttleTimeMs := 0.
	topics := #(  )
]

{ #category : 'reading' }
KafkaListOffsetsResponse >> readFrom: aReader version: version [

	version >= 2 ifTrue: [ throttleTimeMs := aReader int32 ].
	topics := aReader arrayOf: [ KafkaListOffsetsResponseTopic readFrom: aReader version: version ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaListOffsetsResponse >> throttleTimeMs [
	"The duration in milliseconds for which the request was throttled due to a quota violation, or zero if the request did not violate any quota."

	^ throttleTimeMs
]

{ #category : 'accessing' }
KafkaListOffsetsResponse >> throttleTimeMs: anObject [

	throttleTimeMs := anObject
]

{ #category : 'accessing' }
KafkaListOffsetsResponse >> topics [
	"Each topic in the response."

	^ topics
]

{ #category : 'accessing' }
KafkaListOffsetsResponse >> topics: anObject [

	topics := anObject
]

{ #category : 'writing' }
KafkaListOffsetsResponse >> writeOn: aWriter version: version [

	version >= 2 ifTrue: [ aWriter int32: throttleTimeMs ].
	aWriter array: topics do: [ :each | each writeOn: aWriter version: version ].
	self writeTagsOn: aWriter version: version
]
