"
I am the part ForgottenTopic of KafkaFetchRequest. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/FetchRequest.json. Do not change me by hand.
"
Class {
	#name : 'KafkaFetchRequestForgottenTopic',
	#superclass : 'KafkaStruct',
	#instVars : [
		'topic',
		'topicId',
		'partitions'
	],
	#category : 'Kafka-Messages-Fetch',
	#package : 'Kafka-Messages',
	#tag : 'Fetch'
}

{ #category : 'initialization' }
KafkaFetchRequestForgottenTopic >> initialize [

	super initialize.
	topic := ''.
	topicId := UUID nilUUID.
	partitions := #(  )
]

{ #category : 'accessing' }
KafkaFetchRequestForgottenTopic >> partitions [
	"The partitions indexes to forget."

	^ partitions
]

{ #category : 'accessing' }
KafkaFetchRequestForgottenTopic >> partitions: anObject [

	partitions := anObject
]

{ #category : 'reading' }
KafkaFetchRequestForgottenTopic >> readFrom: aReader version: version [

	version <= 12 ifTrue: [ topic := aReader string ].
	version >= 13 ifTrue: [ topicId := aReader uuid ].
	partitions := aReader arrayOf: [ aReader int32 ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaFetchRequestForgottenTopic >> topic [
	"The topic name."

	^ topic
]

{ #category : 'accessing' }
KafkaFetchRequestForgottenTopic >> topic: anObject [

	topic := anObject
]

{ #category : 'accessing' }
KafkaFetchRequestForgottenTopic >> topicId [
	"The unique topic ID."

	^ topicId
]

{ #category : 'accessing' }
KafkaFetchRequestForgottenTopic >> topicId: anObject [

	topicId := anObject
]

{ #category : 'writing' }
KafkaFetchRequestForgottenTopic >> writeOn: aWriter version: version [

	version <= 12 ifTrue: [ aWriter string: topic ].
	version >= 13 ifTrue: [ aWriter uuid: topicId ].
	aWriter array: partitions do: [ :each | aWriter int32: each ].
	self writeTagsOn: aWriter version: version
]
