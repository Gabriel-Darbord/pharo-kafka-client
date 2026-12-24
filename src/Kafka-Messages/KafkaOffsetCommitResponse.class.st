"
I am the message OffsetCommitResponse of Apache Kafka, in the versions 2-10.

```
bytes := KafkaOffsetCommitResponse new bytesInVersion: 10.
KafkaOffsetCommitResponse fromBytes: bytes version: 10
```

KafkaCodeGenerator wrote me from protocol/messages/OffsetCommitResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaOffsetCommitResponse',
	#superclass : 'KafkaResponse',
	#instVars : [
		'throttleTimeMs',
		'topics'
	],
	#category : 'Kafka-Messages-OffsetCommit',
	#package : 'Kafka-Messages',
	#tag : 'OffsetCommit'
}

{ #category : 'versions' }
KafkaOffsetCommitResponse class >> newestVersion [

	^ 10
]

{ #category : 'versions' }
KafkaOffsetCommitResponse class >> oldestFlexibleVersion [

	^ 8
]

{ #category : 'versions' }
KafkaOffsetCommitResponse class >> oldestVersion [

	^ 2
]

{ #category : 'initialization' }
KafkaOffsetCommitResponse >> initialize [

	super initialize.
	throttleTimeMs := 0.
	topics := #(  )
]

{ #category : 'reading' }
KafkaOffsetCommitResponse >> readFrom: aReader version: version [

	version >= 3 ifTrue: [ throttleTimeMs := aReader int32 ].
	topics := aReader arrayOf: [ KafkaOffsetCommitResponseTopic readFrom: aReader version: version ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaOffsetCommitResponse >> throttleTimeMs [
	"The duration in milliseconds for which the request was throttled due to a quota violation, or zero if the request did not violate any quota."

	^ throttleTimeMs
]

{ #category : 'accessing' }
KafkaOffsetCommitResponse >> throttleTimeMs: anObject [

	throttleTimeMs := anObject
]

{ #category : 'accessing' }
KafkaOffsetCommitResponse >> topics [
	"The responses for each topic."

	^ topics
]

{ #category : 'accessing' }
KafkaOffsetCommitResponse >> topics: anObject [

	topics := anObject
]

{ #category : 'writing' }
KafkaOffsetCommitResponse >> writeOn: aWriter version: version [

	version >= 3 ifTrue: [ aWriter int32: throttleTimeMs ].
	aWriter array: topics do: [ :each | each writeOn: aWriter version: version ].
	self writeTagsOn: aWriter version: version
]
