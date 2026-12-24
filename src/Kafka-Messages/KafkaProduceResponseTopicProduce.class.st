"
I am the part TopicProduceResponse of KafkaProduceResponse. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/ProduceResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaProduceResponseTopicProduce',
	#superclass : 'KafkaStruct',
	#instVars : [
		'name',
		'topicId',
		'partitionResponses'
	],
	#category : 'Kafka-Messages-Produce',
	#package : 'Kafka-Messages',
	#tag : 'Produce'
}

{ #category : 'initialization' }
KafkaProduceResponseTopicProduce >> initialize [

	super initialize.
	name := ''.
	topicId := UUID nilUUID.
	partitionResponses := #(  )
]

{ #category : 'accessing' }
KafkaProduceResponseTopicProduce >> name [
	"The topic name."

	^ name
]

{ #category : 'accessing' }
KafkaProduceResponseTopicProduce >> name: anObject [

	name := anObject
]

{ #category : 'accessing' }
KafkaProduceResponseTopicProduce >> partitionResponses [
	"Each partition that we produced to within the topic."

	^ partitionResponses
]

{ #category : 'accessing' }
KafkaProduceResponseTopicProduce >> partitionResponses: anObject [

	partitionResponses := anObject
]

{ #category : 'reading' }
KafkaProduceResponseTopicProduce >> readFrom: aReader version: version [

	version <= 12 ifTrue: [ name := aReader string ].
	version >= 13 ifTrue: [ topicId := aReader uuid ].
	partitionResponses := aReader arrayOf: [ KafkaProduceResponsePartitionProduce readFrom: aReader version: version ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaProduceResponseTopicProduce >> topicId [
	"The unique topic ID"

	^ topicId
]

{ #category : 'accessing' }
KafkaProduceResponseTopicProduce >> topicId: anObject [

	topicId := anObject
]

{ #category : 'writing' }
KafkaProduceResponseTopicProduce >> writeOn: aWriter version: version [

	version <= 12 ifTrue: [ aWriter string: name ].
	version >= 13 ifTrue: [ aWriter uuid: topicId ].
	aWriter array: partitionResponses do: [ :each | each writeOn: aWriter version: version ].
	self writeTagsOn: aWriter version: version
]
