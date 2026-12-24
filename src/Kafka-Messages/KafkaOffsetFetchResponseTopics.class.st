"
I am the part OffsetFetchResponseTopics of KafkaOffsetFetchResponse. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/OffsetFetchResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaOffsetFetchResponseTopics',
	#superclass : 'KafkaStruct',
	#instVars : [
		'name',
		'topicId',
		'partitions'
	],
	#category : 'Kafka-Messages-OffsetFetch',
	#package : 'Kafka-Messages',
	#tag : 'OffsetFetch'
}

{ #category : 'initialization' }
KafkaOffsetFetchResponseTopics >> initialize [

	super initialize.
	name := ''.
	topicId := UUID nilUUID.
	partitions := #(  )
]

{ #category : 'accessing' }
KafkaOffsetFetchResponseTopics >> name [
	"The topic name."

	^ name
]

{ #category : 'accessing' }
KafkaOffsetFetchResponseTopics >> name: anObject [

	name := anObject
]

{ #category : 'accessing' }
KafkaOffsetFetchResponseTopics >> partitions [
	"The responses per partition."

	^ partitions
]

{ #category : 'accessing' }
KafkaOffsetFetchResponseTopics >> partitions: anObject [

	partitions := anObject
]

{ #category : 'reading' }
KafkaOffsetFetchResponseTopics >> readFrom: aReader version: version [

	version <= 9 ifTrue: [ name := aReader string ].
	version >= 10 ifTrue: [ topicId := aReader uuid ].
	partitions := aReader arrayOf: [ KafkaOffsetFetchResponsePartitions readFrom: aReader version: version ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaOffsetFetchResponseTopics >> topicId [
	"The topic ID."

	^ topicId
]

{ #category : 'accessing' }
KafkaOffsetFetchResponseTopics >> topicId: anObject [

	topicId := anObject
]

{ #category : 'writing' }
KafkaOffsetFetchResponseTopics >> writeOn: aWriter version: version [

	version <= 9 ifTrue: [ aWriter string: name ].
	version >= 10 ifTrue: [ aWriter uuid: topicId ].
	aWriter array: partitions do: [ :each | each writeOn: aWriter version: version ].
	self writeTagsOn: aWriter version: version
]
