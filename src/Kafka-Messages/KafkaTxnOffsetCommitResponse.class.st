"
I am the message TxnOffsetCommitResponse of Apache Kafka, in the versions 0-6.

```
bytes := KafkaTxnOffsetCommitResponse new bytesInVersion: 6.
KafkaTxnOffsetCommitResponse fromBytes: bytes version: 6
```

KafkaCodeGenerator wrote me from protocol/messages/TxnOffsetCommitResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaTxnOffsetCommitResponse',
	#superclass : 'KafkaResponse',
	#instVars : [
		'throttleTimeMs',
		'topics'
	],
	#category : 'Kafka-Messages-TxnOffsetCommit',
	#package : 'Kafka-Messages',
	#tag : 'TxnOffsetCommit'
}

{ #category : 'versions' }
KafkaTxnOffsetCommitResponse class >> newestVersion [

	^ 6
]

{ #category : 'versions' }
KafkaTxnOffsetCommitResponse class >> oldestFlexibleVersion [

	^ 3
]

{ #category : 'versions' }
KafkaTxnOffsetCommitResponse class >> oldestVersion [

	^ 0
]

{ #category : 'initialization' }
KafkaTxnOffsetCommitResponse >> initialize [

	super initialize.
	throttleTimeMs := 0.
	topics := #(  )
]

{ #category : 'reading' }
KafkaTxnOffsetCommitResponse >> readFrom: aReader version: version [

	throttleTimeMs := aReader int32.
	topics := aReader arrayOf: [ KafkaTxnOffsetCommitResponseTopic readFrom: aReader version: version ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaTxnOffsetCommitResponse >> throttleTimeMs [
	"The duration in milliseconds for which the request was throttled due to a quota violation, or zero if the request did not violate any quota."

	^ throttleTimeMs
]

{ #category : 'accessing' }
KafkaTxnOffsetCommitResponse >> throttleTimeMs: anObject [

	throttleTimeMs := anObject
]

{ #category : 'accessing' }
KafkaTxnOffsetCommitResponse >> topics [
	"The responses for each topic."

	^ topics
]

{ #category : 'accessing' }
KafkaTxnOffsetCommitResponse >> topics: anObject [

	topics := anObject
]

{ #category : 'writing' }
KafkaTxnOffsetCommitResponse >> writeOn: aWriter version: version [

	aWriter int32: throttleTimeMs.
	aWriter array: topics do: [ :each | each writeOn: aWriter version: version ].
	self writeTagsOn: aWriter version: version
]
