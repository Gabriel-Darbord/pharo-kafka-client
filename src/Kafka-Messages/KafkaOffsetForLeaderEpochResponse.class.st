"
I am the message OffsetForLeaderEpochResponse of Apache Kafka, in the versions 2-4.

```
bytes := KafkaOffsetForLeaderEpochResponse new bytesInVersion: 4.
KafkaOffsetForLeaderEpochResponse fromBytes: bytes version: 4
```

KafkaCodeGenerator wrote me from protocol/messages/OffsetForLeaderEpochResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaOffsetForLeaderEpochResponse',
	#superclass : 'KafkaResponse',
	#instVars : [
		'throttleTimeMs',
		'topics'
	],
	#category : 'Kafka-Messages-OffsetForLeaderEpoch',
	#package : 'Kafka-Messages',
	#tag : 'OffsetForLeaderEpoch'
}

{ #category : 'versions' }
KafkaOffsetForLeaderEpochResponse class >> newestVersion [

	^ 4
]

{ #category : 'versions' }
KafkaOffsetForLeaderEpochResponse class >> oldestFlexibleVersion [

	^ 4
]

{ #category : 'versions' }
KafkaOffsetForLeaderEpochResponse class >> oldestVersion [

	^ 2
]

{ #category : 'initialization' }
KafkaOffsetForLeaderEpochResponse >> initialize [

	super initialize.
	throttleTimeMs := 0.
	topics := #(  )
]

{ #category : 'reading' }
KafkaOffsetForLeaderEpochResponse >> readFrom: aReader version: version [

	throttleTimeMs := aReader int32.
	topics := aReader arrayOf: [ KafkaOffsetForLeaderEpochResponseOffsetForLeaderTopicResult readFrom: aReader version: version ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaOffsetForLeaderEpochResponse >> throttleTimeMs [
	"The duration in milliseconds for which the request was throttled due to a quota violation, or zero if the request did not violate any quota."

	^ throttleTimeMs
]

{ #category : 'accessing' }
KafkaOffsetForLeaderEpochResponse >> throttleTimeMs: anObject [

	throttleTimeMs := anObject
]

{ #category : 'accessing' }
KafkaOffsetForLeaderEpochResponse >> topics [
	"Each topic we fetched offsets for."

	^ topics
]

{ #category : 'accessing' }
KafkaOffsetForLeaderEpochResponse >> topics: anObject [

	topics := anObject
]

{ #category : 'writing' }
KafkaOffsetForLeaderEpochResponse >> writeOn: aWriter version: version [

	aWriter int32: throttleTimeMs.
	aWriter array: topics do: [ :each | each writeOn: aWriter version: version ].
	self writeTagsOn: aWriter version: version
]
