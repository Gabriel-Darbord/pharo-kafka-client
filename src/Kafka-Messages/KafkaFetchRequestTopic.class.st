"
I am the part FetchTopic of KafkaFetchRequest. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/FetchRequest.json. Do not change me by hand.
"
Class {
	#name : 'KafkaFetchRequestTopic',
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
KafkaFetchRequestTopic >> initialize [

	super initialize.
	topic := ''.
	topicId := UUID nilUUID.
	partitions := #(  )
]

{ #category : 'accessing' }
KafkaFetchRequestTopic >> partitions [
	"The partitions to fetch."

	^ partitions
]

{ #category : 'accessing' }
KafkaFetchRequestTopic >> partitions: anObject [

	partitions := anObject
]

{ #category : 'reading' }
KafkaFetchRequestTopic >> readFrom: aReader version: version [

	version <= 12 ifTrue: [ topic := aReader string ].
	version >= 13 ifTrue: [ topicId := aReader uuid ].
	partitions := aReader arrayOf: [ KafkaFetchRequestPartition readFrom: aReader version: version ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaFetchRequestTopic >> topic [
	"The name of the topic to fetch."

	^ topic
]

{ #category : 'accessing' }
KafkaFetchRequestTopic >> topic: anObject [

	topic := anObject
]

{ #category : 'accessing' }
KafkaFetchRequestTopic >> topicId [
	"The unique topic ID."

	^ topicId
]

{ #category : 'accessing' }
KafkaFetchRequestTopic >> topicId: anObject [

	topicId := anObject
]

{ #category : 'writing' }
KafkaFetchRequestTopic >> writeOn: aWriter version: version [

	version <= 12 ifTrue: [ aWriter string: topic ].
	version >= 13 ifTrue: [ aWriter uuid: topicId ].
	aWriter array: partitions do: [ :each | each writeOn: aWriter version: version ].
	self writeTagsOn: aWriter version: version
]
