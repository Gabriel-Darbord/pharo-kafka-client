"
I am the part CreatableTopicResult of KafkaCreateTopicsResponse. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/CreateTopicsResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaCreateTopicsResponseCreatableTopicResult',
	#superclass : 'KafkaStruct',
	#instVars : [
		'name',
		'topicId',
		'errorCode',
		'errorMessage',
		'topicConfigErrorCode',
		'numPartitions',
		'replicationFactor',
		'configs'
	],
	#category : 'Kafka-Messages-CreateTopics',
	#package : 'Kafka-Messages',
	#tag : 'CreateTopics'
}

{ #category : 'accessing' }
KafkaCreateTopicsResponseCreatableTopicResult >> configs [
	"Configuration of the topic."

	^ configs
]

{ #category : 'accessing' }
KafkaCreateTopicsResponseCreatableTopicResult >> configs: anObject [

	configs := anObject
]

{ #category : 'accessing' }
KafkaCreateTopicsResponseCreatableTopicResult >> errorCode [
	"The error code, or 0 if there was no error."

	^ errorCode
]

{ #category : 'accessing' }
KafkaCreateTopicsResponseCreatableTopicResult >> errorCode: anObject [

	errorCode := anObject
]

{ #category : 'accessing' }
KafkaCreateTopicsResponseCreatableTopicResult >> errorMessage [
	"The error message, or null if there was no error."

	^ errorMessage
]

{ #category : 'accessing' }
KafkaCreateTopicsResponseCreatableTopicResult >> errorMessage: anObject [

	errorMessage := anObject
]

{ #category : 'initialization' }
KafkaCreateTopicsResponseCreatableTopicResult >> initialize [

	super initialize.
	name := ''.
	topicId := UUID nilUUID.
	errorCode := 0.
	errorMessage := ''.
	topicConfigErrorCode := 0.
	numPartitions := -1.
	replicationFactor := -1.
	configs := #(  )
]

{ #category : 'accessing' }
KafkaCreateTopicsResponseCreatableTopicResult >> name [
	"The topic name."

	^ name
]

{ #category : 'accessing' }
KafkaCreateTopicsResponseCreatableTopicResult >> name: anObject [

	name := anObject
]

{ #category : 'accessing' }
KafkaCreateTopicsResponseCreatableTopicResult >> numPartitions [
	"Number of partitions of the topic."

	^ numPartitions
]

{ #category : 'accessing' }
KafkaCreateTopicsResponseCreatableTopicResult >> numPartitions: anObject [

	numPartitions := anObject
]

{ #category : 'reading' }
KafkaCreateTopicsResponseCreatableTopicResult >> readFrom: aReader version: version [

	name := aReader string.
	version >= 7 ifTrue: [ topicId := aReader uuid ].
	errorCode := aReader int16.
	errorMessage := aReader nullableString.
	version >= 5 ifTrue: [ numPartitions := aReader int32 ].
	version >= 5 ifTrue: [ replicationFactor := aReader int16 ].
	version >= 5 ifTrue: [ configs := aReader nullableArrayOf: [ KafkaCreateTopicsResponseCreatableTopicConfigs readFrom: aReader version: version ] ].
	self readTagsFrom: aReader version: version
]

{ #category : 'reading' }
KafkaCreateTopicsResponseCreatableTopicResult >> readTag: tag from: aReader version: version [

	(tag = 0 and: [ version >= 5 ]) ifTrue: [
		topicConfigErrorCode := aReader int16.
		^ true ].
	^ false
]

{ #category : 'accessing' }
KafkaCreateTopicsResponseCreatableTopicResult >> replicationFactor [
	"Replication factor of the topic."

	^ replicationFactor
]

{ #category : 'accessing' }
KafkaCreateTopicsResponseCreatableTopicResult >> replicationFactor: anObject [

	replicationFactor := anObject
]

{ #category : 'accessing' }
KafkaCreateTopicsResponseCreatableTopicResult >> topicConfigErrorCode [
	"Optional topic config error returned if configs are not returned in the response."

	^ topicConfigErrorCode
]

{ #category : 'accessing' }
KafkaCreateTopicsResponseCreatableTopicResult >> topicConfigErrorCode: anObject [

	topicConfigErrorCode := anObject
]

{ #category : 'accessing' }
KafkaCreateTopicsResponseCreatableTopicResult >> topicId [
	"The unique topic ID."

	^ topicId
]

{ #category : 'accessing' }
KafkaCreateTopicsResponseCreatableTopicResult >> topicId: anObject [

	topicId := anObject
]

{ #category : 'writing' }
KafkaCreateTopicsResponseCreatableTopicResult >> writeOn: aWriter version: version [

	aWriter string: name.
	version >= 7 ifTrue: [ aWriter uuid: topicId ].
	aWriter int16: errorCode.
	aWriter nullableString: errorMessage.
	version >= 5 ifTrue: [ aWriter int32: numPartitions ].
	version >= 5 ifTrue: [ aWriter int16: replicationFactor ].
	version >= 5 ifTrue: [ aWriter nullableArray: configs do: [ :each | each writeOn: aWriter version: version ] ].
	self writeTagsOn: aWriter version: version
]

{ #category : 'writing' }
KafkaCreateTopicsResponseCreatableTopicResult >> writeTagsInto: fields version: version [

	version >= 5 ifTrue: [ topicConfigErrorCode = 0 ifFalse: [ self tag: 0 into: fields with: [ :writer | writer int16: topicConfigErrorCode ] ] ]
]
