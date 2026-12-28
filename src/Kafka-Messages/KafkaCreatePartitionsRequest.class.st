"
I am the message CreatePartitionsRequest of Apache Kafka, in the versions 0-3.

```
bytes := KafkaCreatePartitionsRequest new bytesInVersion: 3.
KafkaCreatePartitionsRequest fromBytes: bytes version: 3
```

KafkaCodeGenerator wrote me from protocol/messages/CreatePartitionsRequest.json. Do not change me by hand.
"
Class {
	#name : 'KafkaCreatePartitionsRequest',
	#superclass : 'KafkaRequest',
	#instVars : [
		'topics',
		'timeoutMs',
		'validateOnly'
	],
	#category : 'Kafka-Messages-CreatePartitions',
	#package : 'Kafka-Messages',
	#tag : 'CreatePartitions'
}

{ #category : 'accessing' }
KafkaCreatePartitionsRequest class >> apiKey [

	^ 37
]

{ #category : 'versions' }
KafkaCreatePartitionsRequest class >> newestVersion [

	^ 3
]

{ #category : 'versions' }
KafkaCreatePartitionsRequest class >> oldestFlexibleVersion [

	^ 2
]

{ #category : 'versions' }
KafkaCreatePartitionsRequest class >> oldestVersion [

	^ 0
]

{ #category : 'accessing' }
KafkaCreatePartitionsRequest class >> responseClass [

	^ KafkaCreatePartitionsResponse
]

{ #category : 'initialization' }
KafkaCreatePartitionsRequest >> initialize [

	super initialize.
	topics := #(  ).
	timeoutMs := 0.
	validateOnly := false
]

{ #category : 'reading' }
KafkaCreatePartitionsRequest >> readFrom: aReader version: version [

	topics := aReader arrayOf: [ KafkaCreatePartitionsRequestTopic readFrom: aReader version: version ].
	timeoutMs := aReader int32.
	validateOnly := aReader boolean.
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaCreatePartitionsRequest >> timeoutMs [
	"The time in ms to wait for the partitions to be created."

	^ timeoutMs
]

{ #category : 'accessing' }
KafkaCreatePartitionsRequest >> timeoutMs: anObject [

	timeoutMs := anObject
]

{ #category : 'accessing' }
KafkaCreatePartitionsRequest >> topics [
	"Each topic that we want to create new partitions inside."

	^ topics
]

{ #category : 'accessing' }
KafkaCreatePartitionsRequest >> topics: anObject [

	topics := anObject
]

{ #category : 'accessing' }
KafkaCreatePartitionsRequest >> validateOnly [
	"If true, then validate the request, but don't actually increase the number of partitions."

	^ validateOnly
]

{ #category : 'accessing' }
KafkaCreatePartitionsRequest >> validateOnly: anObject [

	validateOnly := anObject
]

{ #category : 'writing' }
KafkaCreatePartitionsRequest >> writeOn: aWriter version: version [

	aWriter array: topics do: [ :each | each writeOn: aWriter version: version ].
	aWriter int32: timeoutMs.
	aWriter boolean: validateOnly.
	self writeTagsOn: aWriter version: version
]
