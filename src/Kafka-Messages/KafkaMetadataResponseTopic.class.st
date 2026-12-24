"
I am the part MetadataResponseTopic of KafkaMetadataResponse. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/MetadataResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaMetadataResponseTopic',
	#superclass : 'KafkaStruct',
	#instVars : [
		'errorCode',
		'name',
		'topicId',
		'isInternal',
		'partitions',
		'topicAuthorizedOperations'
	],
	#category : 'Kafka-Messages-Metadata',
	#package : 'Kafka-Messages',
	#tag : 'Metadata'
}

{ #category : 'accessing' }
KafkaMetadataResponseTopic >> errorCode [
	"The topic error, or 0 if there was no error."

	^ errorCode
]

{ #category : 'accessing' }
KafkaMetadataResponseTopic >> errorCode: anObject [

	errorCode := anObject
]

{ #category : 'initialization' }
KafkaMetadataResponseTopic >> initialize [

	super initialize.
	errorCode := 0.
	name := ''.
	topicId := UUID nilUUID.
	isInternal := false.
	partitions := #(  ).
	topicAuthorizedOperations := -2147483648
]

{ #category : 'accessing' }
KafkaMetadataResponseTopic >> isInternal [
	"True if the topic is internal."

	^ isInternal
]

{ #category : 'accessing' }
KafkaMetadataResponseTopic >> isInternal: anObject [

	isInternal := anObject
]

{ #category : 'accessing' }
KafkaMetadataResponseTopic >> name [
	"The topic name. Null for non-existing topics queried by ID. This is never null when ErrorCode is zero. One of Name and TopicId is always populated."

	^ name
]

{ #category : 'accessing' }
KafkaMetadataResponseTopic >> name: anObject [

	name := anObject
]

{ #category : 'accessing' }
KafkaMetadataResponseTopic >> partitions [
	"Each partition in the topic."

	^ partitions
]

{ #category : 'accessing' }
KafkaMetadataResponseTopic >> partitions: anObject [

	partitions := anObject
]

{ #category : 'reading' }
KafkaMetadataResponseTopic >> readFrom: aReader version: version [

	errorCode := aReader int16.
	name := aReader nullableString.
	(version >= 12 or: [ name isNotNil ]) ifFalse: [ aReader missing: 'name' ].
	version >= 10 ifTrue: [ topicId := aReader uuid ].
	version >= 1 ifTrue: [ isInternal := aReader boolean ].
	partitions := aReader arrayOf: [ KafkaMetadataResponsePartition readFrom: aReader version: version ].
	version >= 8 ifTrue: [ topicAuthorizedOperations := aReader int32 ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaMetadataResponseTopic >> topicAuthorizedOperations [
	"32-bit bitfield to represent authorized operations for this topic."

	^ topicAuthorizedOperations
]

{ #category : 'accessing' }
KafkaMetadataResponseTopic >> topicAuthorizedOperations: anObject [

	topicAuthorizedOperations := anObject
]

{ #category : 'accessing' }
KafkaMetadataResponseTopic >> topicId [
	"The topic id. Zero for non-existing topics queried by name. This is never zero when ErrorCode is zero. One of Name and TopicId is always populated."

	^ topicId
]

{ #category : 'accessing' }
KafkaMetadataResponseTopic >> topicId: anObject [

	topicId := anObject
]

{ #category : 'writing' }
KafkaMetadataResponseTopic >> writeOn: aWriter version: version [

	aWriter int16: errorCode.
	(version >= 12 or: [ name isNotNil ]) ifFalse: [ self refuse: 'nil as name' version: version ].
	aWriter nullableString: name.
	version >= 10 ifTrue: [ aWriter uuid: topicId ].
	version >= 1 ifTrue: [ aWriter boolean: isInternal ].
	aWriter array: partitions do: [ :each | each writeOn: aWriter version: version ].
	version >= 8
		ifTrue: [ aWriter int32: topicAuthorizedOperations ]
		ifFalse: [ topicAuthorizedOperations = -2147483648 ifFalse: [ self refuse: 'topicAuthorizedOperations' version: version ] ].
	self writeTagsOn: aWriter version: version
]
