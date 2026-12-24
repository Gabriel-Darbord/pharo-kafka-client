"
I am the part OffsetFetchRequestTopics of KafkaOffsetFetchRequest. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/OffsetFetchRequest.json. Do not change me by hand.
"
Class {
	#name : 'KafkaOffsetFetchRequestTopics',
	#superclass : 'KafkaStruct',
	#instVars : [
		'name',
		'topicId',
		'partitionIndexes'
	],
	#category : 'Kafka-Messages-OffsetFetch',
	#package : 'Kafka-Messages',
	#tag : 'OffsetFetch'
}

{ #category : 'initialization' }
KafkaOffsetFetchRequestTopics >> initialize [

	super initialize.
	name := ''.
	topicId := UUID nilUUID.
	partitionIndexes := #(  )
]

{ #category : 'accessing' }
KafkaOffsetFetchRequestTopics >> name [
	"The topic name."

	^ name
]

{ #category : 'accessing' }
KafkaOffsetFetchRequestTopics >> name: anObject [

	name := anObject
]

{ #category : 'accessing' }
KafkaOffsetFetchRequestTopics >> partitionIndexes [
	"The partition indexes we would like to fetch offsets for."

	^ partitionIndexes
]

{ #category : 'accessing' }
KafkaOffsetFetchRequestTopics >> partitionIndexes: anObject [

	partitionIndexes := anObject
]

{ #category : 'reading' }
KafkaOffsetFetchRequestTopics >> readFrom: aReader version: version [

	version <= 9 ifTrue: [ name := aReader string ].
	version >= 10 ifTrue: [ topicId := aReader uuid ].
	partitionIndexes := aReader arrayOf: [ aReader int32 ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaOffsetFetchRequestTopics >> topicId [
	"The topic ID."

	^ topicId
]

{ #category : 'accessing' }
KafkaOffsetFetchRequestTopics >> topicId: anObject [

	topicId := anObject
]

{ #category : 'writing' }
KafkaOffsetFetchRequestTopics >> writeOn: aWriter version: version [

	version <= 9 ifTrue: [ aWriter string: name ].
	version >= 10 ifTrue: [ aWriter uuid: topicId ].
	aWriter array: partitionIndexes do: [ :each | aWriter int32: each ].
	self writeTagsOn: aWriter version: version
]
