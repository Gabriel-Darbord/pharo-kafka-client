"
I am the message MetadataRequest of Apache Kafka, in the versions 0-13.

```
bytes := KafkaMetadataRequest new bytesInVersion: 13.
KafkaMetadataRequest fromBytes: bytes version: 13
```

KafkaCodeGenerator wrote me from protocol/messages/MetadataRequest.json. Do not change me by hand.
"
Class {
	#name : 'KafkaMetadataRequest',
	#superclass : 'KafkaRequest',
	#instVars : [
		'topics',
		'allowAutoTopicCreation',
		'includeClusterAuthorizedOperations',
		'includeTopicAuthorizedOperations'
	],
	#category : 'Kafka-Messages-Metadata',
	#package : 'Kafka-Messages',
	#tag : 'Metadata'
}

{ #category : 'accessing' }
KafkaMetadataRequest class >> apiKey [

	^ 3
]

{ #category : 'versions' }
KafkaMetadataRequest class >> newestVersion [

	^ 13
]

{ #category : 'versions' }
KafkaMetadataRequest class >> oldestFlexibleVersion [

	^ 9
]

{ #category : 'versions' }
KafkaMetadataRequest class >> oldestVersion [

	^ 0
]

{ #category : 'accessing' }
KafkaMetadataRequest class >> responseClass [

	^ KafkaMetadataResponse
]

{ #category : 'accessing' }
KafkaMetadataRequest >> allowAutoTopicCreation [
	"If this is true, the broker may auto-create topics that we requested which do not already exist, if it is configured to do so."

	^ allowAutoTopicCreation
]

{ #category : 'accessing' }
KafkaMetadataRequest >> allowAutoTopicCreation: anObject [

	allowAutoTopicCreation := anObject
]

{ #category : 'accessing' }
KafkaMetadataRequest >> includeClusterAuthorizedOperations [
	"Whether to include cluster authorized operations."

	^ includeClusterAuthorizedOperations
]

{ #category : 'accessing' }
KafkaMetadataRequest >> includeClusterAuthorizedOperations: anObject [

	includeClusterAuthorizedOperations := anObject
]

{ #category : 'accessing' }
KafkaMetadataRequest >> includeTopicAuthorizedOperations [
	"Whether to include topic authorized operations."

	^ includeTopicAuthorizedOperations
]

{ #category : 'accessing' }
KafkaMetadataRequest >> includeTopicAuthorizedOperations: anObject [

	includeTopicAuthorizedOperations := anObject
]

{ #category : 'initialization' }
KafkaMetadataRequest >> initialize [

	super initialize.
	topics := #(  ).
	allowAutoTopicCreation := true.
	includeClusterAuthorizedOperations := false.
	includeTopicAuthorizedOperations := false
]

{ #category : 'reading' }
KafkaMetadataRequest >> readFrom: aReader version: version [

	topics := aReader nullableArrayOf: [ KafkaMetadataRequestTopic readFrom: aReader version: version ].
	(version >= 1 or: [ topics isNotNil ]) ifFalse: [ aReader missing: 'topics' ].
	version >= 4 ifTrue: [ allowAutoTopicCreation := aReader boolean ].
	(version between: 8 and: 10) ifTrue: [ includeClusterAuthorizedOperations := aReader boolean ].
	version >= 8 ifTrue: [ includeTopicAuthorizedOperations := aReader boolean ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaMetadataRequest >> topics [
	"The topics to fetch metadata for."

	^ topics
]

{ #category : 'accessing' }
KafkaMetadataRequest >> topics: anObject [

	topics := anObject
]

{ #category : 'writing' }
KafkaMetadataRequest >> writeOn: aWriter version: version [

	(version >= 1 or: [ topics isNotNil ]) ifFalse: [ self refuse: 'nil as topics' version: version ].
	aWriter nullableArray: topics do: [ :each | each writeOn: aWriter version: version ].
	version >= 4
		ifTrue: [ aWriter boolean: allowAutoTopicCreation ]
		ifFalse: [ allowAutoTopicCreation ifFalse: [ self refuse: 'allowAutoTopicCreation' version: version ] ].
	(version between: 8 and: 10)
		ifTrue: [ aWriter boolean: includeClusterAuthorizedOperations ]
		ifFalse: [ includeClusterAuthorizedOperations ifTrue: [ self refuse: 'includeClusterAuthorizedOperations' version: version ] ].
	version >= 8
		ifTrue: [ aWriter boolean: includeTopicAuthorizedOperations ]
		ifFalse: [ includeTopicAuthorizedOperations ifTrue: [ self refuse: 'includeTopicAuthorizedOperations' version: version ] ].
	self writeTagsOn: aWriter version: version
]
