"
I am the part FetchableTopicResponse of KafkaFetchResponse. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/FetchResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaFetchResponseFetchableTopic',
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
KafkaFetchResponseFetchableTopic >> initialize [

	super initialize.
	topic := ''.
	topicId := UUID nilUUID.
	partitions := #(  )
]

{ #category : 'accessing' }
KafkaFetchResponseFetchableTopic >> partitions [
	"The topic partitions."

	^ partitions
]

{ #category : 'accessing' }
KafkaFetchResponseFetchableTopic >> partitions: anObject [

	partitions := anObject
]

{ #category : 'reading' }
KafkaFetchResponseFetchableTopic >> readFrom: aReader version: version [

	version <= 12 ifTrue: [ topic := aReader string ].
	version >= 13 ifTrue: [ topicId := aReader uuid ].
	partitions := aReader arrayOf: [ KafkaFetchResponsePartitionData readFrom: aReader version: version ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaFetchResponseFetchableTopic >> topic [
	"The topic name."

	^ topic
]

{ #category : 'accessing' }
KafkaFetchResponseFetchableTopic >> topic: anObject [

	topic := anObject
]

{ #category : 'accessing' }
KafkaFetchResponseFetchableTopic >> topicId [
	"The unique topic ID."

	^ topicId
]

{ #category : 'accessing' }
KafkaFetchResponseFetchableTopic >> topicId: anObject [

	topicId := anObject
]

{ #category : 'writing' }
KafkaFetchResponseFetchableTopic >> writeOn: aWriter version: version [

	version <= 12 ifTrue: [ aWriter string: topic ].
	version >= 13 ifTrue: [ aWriter uuid: topicId ].
	aWriter array: partitions do: [ :each | each writeOn: aWriter version: version ].
	self writeTagsOn: aWriter version: version
]
