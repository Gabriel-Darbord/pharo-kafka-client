"
I am the message CreatePartitionsResponse of Apache Kafka, in the versions 0-3.

```
bytes := KafkaCreatePartitionsResponse new bytesInVersion: 3.
KafkaCreatePartitionsResponse fromBytes: bytes version: 3
```

KafkaCodeGenerator wrote me from protocol/messages/CreatePartitionsResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaCreatePartitionsResponse',
	#superclass : 'KafkaResponse',
	#instVars : [
		'throttleTimeMs',
		'results'
	],
	#category : 'Kafka-Messages-CreatePartitions',
	#package : 'Kafka-Messages',
	#tag : 'CreatePartitions'
}

{ #category : 'versions' }
KafkaCreatePartitionsResponse class >> newestVersion [

	^ 3
]

{ #category : 'versions' }
KafkaCreatePartitionsResponse class >> oldestFlexibleVersion [

	^ 2
]

{ #category : 'versions' }
KafkaCreatePartitionsResponse class >> oldestVersion [

	^ 0
]

{ #category : 'initialization' }
KafkaCreatePartitionsResponse >> initialize [

	super initialize.
	throttleTimeMs := 0.
	results := #(  )
]

{ #category : 'reading' }
KafkaCreatePartitionsResponse >> readFrom: aReader version: version [

	throttleTimeMs := aReader int32.
	results := aReader arrayOf: [ KafkaCreatePartitionsResponseTopicResult readFrom: aReader version: version ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaCreatePartitionsResponse >> results [
	"The partition creation results for each topic."

	^ results
]

{ #category : 'accessing' }
KafkaCreatePartitionsResponse >> results: anObject [

	results := anObject
]

{ #category : 'accessing' }
KafkaCreatePartitionsResponse >> throttleTimeMs [
	"The duration in milliseconds for which the request was throttled due to a quota violation, or zero if the request did not violate any quota."

	^ throttleTimeMs
]

{ #category : 'accessing' }
KafkaCreatePartitionsResponse >> throttleTimeMs: anObject [

	throttleTimeMs := anObject
]

{ #category : 'writing' }
KafkaCreatePartitionsResponse >> writeOn: aWriter version: version [

	aWriter int32: throttleTimeMs.
	aWriter array: results do: [ :each | each writeOn: aWriter version: version ].
	self writeTagsOn: aWriter version: version
]
