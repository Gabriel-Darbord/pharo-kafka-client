"
I am the message CreateTopicsRequest of Apache Kafka, in the versions 2-7.

```
bytes := KafkaCreateTopicsRequest new bytesInVersion: 7.
KafkaCreateTopicsRequest fromBytes: bytes version: 7
```

KafkaCodeGenerator wrote me from protocol/messages/CreateTopicsRequest.json. Do not change me by hand.
"
Class {
	#name : 'KafkaCreateTopicsRequest',
	#superclass : 'KafkaRequest',
	#instVars : [
		'topics',
		'timeoutMs',
		'validateOnly'
	],
	#category : 'Kafka-Messages-CreateTopics',
	#package : 'Kafka-Messages',
	#tag : 'CreateTopics'
}

{ #category : 'accessing' }
KafkaCreateTopicsRequest class >> apiKey [

	^ 19
]

{ #category : 'versions' }
KafkaCreateTopicsRequest class >> newestVersion [

	^ 7
]

{ #category : 'versions' }
KafkaCreateTopicsRequest class >> oldestFlexibleVersion [

	^ 5
]

{ #category : 'versions' }
KafkaCreateTopicsRequest class >> oldestVersion [

	^ 2
]

{ #category : 'accessing' }
KafkaCreateTopicsRequest class >> responseClass [

	^ KafkaCreateTopicsResponse
]

{ #category : 'initialization' }
KafkaCreateTopicsRequest >> initialize [

	super initialize.
	topics := #(  ).
	timeoutMs := 60000.
	validateOnly := false
]

{ #category : 'reading' }
KafkaCreateTopicsRequest >> readFrom: aReader version: version [

	topics := aReader arrayOf: [ KafkaCreateTopicsRequestCreatableTopic readFrom: aReader version: version ].
	timeoutMs := aReader int32.
	validateOnly := aReader boolean.
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaCreateTopicsRequest >> timeoutMs [
	"How long to wait in milliseconds before timing out the request."

	^ timeoutMs
]

{ #category : 'accessing' }
KafkaCreateTopicsRequest >> timeoutMs: anObject [

	timeoutMs := anObject
]

{ #category : 'accessing' }
KafkaCreateTopicsRequest >> topics [
	"The topics to create."

	^ topics
]

{ #category : 'accessing' }
KafkaCreateTopicsRequest >> topics: anObject [

	topics := anObject
]

{ #category : 'accessing' }
KafkaCreateTopicsRequest >> validateOnly [
	"If true, check that the topics can be created as specified, but don't create anything."

	^ validateOnly
]

{ #category : 'accessing' }
KafkaCreateTopicsRequest >> validateOnly: anObject [

	validateOnly := anObject
]

{ #category : 'writing' }
KafkaCreateTopicsRequest >> writeOn: aWriter version: version [

	aWriter array: topics do: [ :each | each writeOn: aWriter version: version ].
	aWriter int32: timeoutMs.
	aWriter boolean: validateOnly.
	self writeTagsOn: aWriter version: version
]
