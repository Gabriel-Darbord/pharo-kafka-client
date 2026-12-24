"
I am the message DeleteTopicsRequest of Apache Kafka, in the versions 1-6.

```
bytes := KafkaDeleteTopicsRequest new bytesInVersion: 6.
KafkaDeleteTopicsRequest fromBytes: bytes version: 6
```

KafkaCodeGenerator wrote me from protocol/messages/DeleteTopicsRequest.json. Do not change me by hand.
"
Class {
	#name : 'KafkaDeleteTopicsRequest',
	#superclass : 'KafkaRequest',
	#instVars : [
		'topics',
		'topicNames',
		'timeoutMs'
	],
	#category : 'Kafka-Messages-DeleteTopics',
	#package : 'Kafka-Messages',
	#tag : 'DeleteTopics'
}

{ #category : 'accessing' }
KafkaDeleteTopicsRequest class >> apiKey [

	^ 20
]

{ #category : 'versions' }
KafkaDeleteTopicsRequest class >> newestVersion [

	^ 6
]

{ #category : 'versions' }
KafkaDeleteTopicsRequest class >> oldestFlexibleVersion [

	^ 4
]

{ #category : 'versions' }
KafkaDeleteTopicsRequest class >> oldestVersion [

	^ 1
]

{ #category : 'accessing' }
KafkaDeleteTopicsRequest class >> responseClass [

	^ KafkaDeleteTopicsResponse
]

{ #category : 'initialization' }
KafkaDeleteTopicsRequest >> initialize [

	super initialize.
	topics := #(  ).
	topicNames := #(  ).
	timeoutMs := 0
]

{ #category : 'reading' }
KafkaDeleteTopicsRequest >> readFrom: aReader version: version [

	version >= 6 ifTrue: [ topics := aReader arrayOf: [ KafkaDeleteTopicsRequestDeleteTopicState readFrom: aReader version: version ] ].
	version <= 5 ifTrue: [ topicNames := aReader arrayOf: [ aReader string ] ].
	timeoutMs := aReader int32.
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaDeleteTopicsRequest >> timeoutMs [
	"The length of time in milliseconds to wait for the deletions to complete."

	^ timeoutMs
]

{ #category : 'accessing' }
KafkaDeleteTopicsRequest >> timeoutMs: anObject [

	timeoutMs := anObject
]

{ #category : 'accessing' }
KafkaDeleteTopicsRequest >> topicNames [
	"The names of the topics to delete."

	^ topicNames
]

{ #category : 'accessing' }
KafkaDeleteTopicsRequest >> topicNames: anObject [

	topicNames := anObject
]

{ #category : 'accessing' }
KafkaDeleteTopicsRequest >> topics [
	"The name or topic ID of the topic."

	^ topics
]

{ #category : 'accessing' }
KafkaDeleteTopicsRequest >> topics: anObject [

	topics := anObject
]

{ #category : 'writing' }
KafkaDeleteTopicsRequest >> writeOn: aWriter version: version [

	version >= 6
		ifTrue: [ aWriter array: topics do: [ :each | each writeOn: aWriter version: version ] ]
		ifFalse: [ topics isEmpty ifFalse: [ self refuse: 'topics' version: version ] ].
	version <= 5 ifTrue: [ aWriter array: topicNames do: [ :each | aWriter string: each ] ].
	aWriter int32: timeoutMs.
	self writeTagsOn: aWriter version: version
]
