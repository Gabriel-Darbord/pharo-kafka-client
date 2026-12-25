"
I am the message AddPartitionsToTxnResponse of Apache Kafka, in the versions 0-5.

```
bytes := KafkaAddPartitionsToTxnResponse new bytesInVersion: 5.
KafkaAddPartitionsToTxnResponse fromBytes: bytes version: 5
```

KafkaCodeGenerator wrote me from protocol/messages/AddPartitionsToTxnResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaAddPartitionsToTxnResponse',
	#superclass : 'KafkaResponse',
	#instVars : [
		'throttleTimeMs',
		'errorCode',
		'resultsByTransaction',
		'resultsByTopicV3AndBelow'
	],
	#category : 'Kafka-Messages-AddPartitionsToTxn',
	#package : 'Kafka-Messages',
	#tag : 'AddPartitionsToTxn'
}

{ #category : 'versions' }
KafkaAddPartitionsToTxnResponse class >> newestVersion [

	^ 5
]

{ #category : 'versions' }
KafkaAddPartitionsToTxnResponse class >> oldestFlexibleVersion [

	^ 3
]

{ #category : 'versions' }
KafkaAddPartitionsToTxnResponse class >> oldestVersion [

	^ 0
]

{ #category : 'accessing' }
KafkaAddPartitionsToTxnResponse >> errorCode [
	"The response top level error code."

	^ errorCode
]

{ #category : 'accessing' }
KafkaAddPartitionsToTxnResponse >> errorCode: anObject [

	errorCode := anObject
]

{ #category : 'initialization' }
KafkaAddPartitionsToTxnResponse >> initialize [

	super initialize.
	throttleTimeMs := 0.
	errorCode := 0.
	resultsByTransaction := #(  ).
	resultsByTopicV3AndBelow := #(  )
]

{ #category : 'reading' }
KafkaAddPartitionsToTxnResponse >> readFrom: aReader version: version [

	throttleTimeMs := aReader int32.
	version >= 4 ifTrue: [ errorCode := aReader int16 ].
	version >= 4 ifTrue: [ resultsByTransaction := aReader arrayOf: [ KafkaAddPartitionsToTxnResponseResult readFrom: aReader version: version ] ].
	version <= 3 ifTrue: [ resultsByTopicV3AndBelow := aReader arrayOf: [ KafkaAddPartitionsToTxnResponseTopicResult readFrom: aReader version: version ] ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaAddPartitionsToTxnResponse >> resultsByTopicV3AndBelow [
	"The results for each topic."

	^ resultsByTopicV3AndBelow
]

{ #category : 'accessing' }
KafkaAddPartitionsToTxnResponse >> resultsByTopicV3AndBelow: anObject [

	resultsByTopicV3AndBelow := anObject
]

{ #category : 'accessing' }
KafkaAddPartitionsToTxnResponse >> resultsByTransaction [
	"Results categorized by transactional ID."

	^ resultsByTransaction
]

{ #category : 'accessing' }
KafkaAddPartitionsToTxnResponse >> resultsByTransaction: anObject [

	resultsByTransaction := anObject
]

{ #category : 'accessing' }
KafkaAddPartitionsToTxnResponse >> throttleTimeMs [
	"Duration in milliseconds for which the request was throttled due to a quota violation, or zero if the request did not violate any quota."

	^ throttleTimeMs
]

{ #category : 'accessing' }
KafkaAddPartitionsToTxnResponse >> throttleTimeMs: anObject [

	throttleTimeMs := anObject
]

{ #category : 'writing' }
KafkaAddPartitionsToTxnResponse >> writeOn: aWriter version: version [

	aWriter int32: throttleTimeMs.
	version >= 4 ifTrue: [ aWriter int16: errorCode ].
	version >= 4
		ifTrue: [ aWriter array: resultsByTransaction do: [ :each | each writeOn: aWriter version: version ] ]
		ifFalse: [ resultsByTransaction isEmpty ifFalse: [ self refuse: 'resultsByTransaction' version: version ] ].
	version <= 3
		ifTrue: [ aWriter array: resultsByTopicV3AndBelow do: [ :each | each writeOn: aWriter version: version ] ]
		ifFalse: [ resultsByTopicV3AndBelow isEmpty ifFalse: [ self refuse: 'resultsByTopicV3AndBelow' version: version ] ].
	self writeTagsOn: aWriter version: version
]
