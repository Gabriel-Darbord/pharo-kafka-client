"
I am the part TopicProduceData of KafkaProduceRequest. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/ProduceRequest.json. Do not change me by hand.
"
Class {
	#name : 'KafkaProduceRequestTopicProduceData',
	#superclass : 'KafkaStruct',
	#instVars : [
		'name',
		'topicId',
		'partitionData'
	],
	#category : 'Kafka-Messages-Produce',
	#package : 'Kafka-Messages',
	#tag : 'Produce'
}

{ #category : 'initialization' }
KafkaProduceRequestTopicProduceData >> initialize [

	super initialize.
	name := ''.
	topicId := UUID nilUUID.
	partitionData := #(  )
]

{ #category : 'accessing' }
KafkaProduceRequestTopicProduceData >> name [
	"The topic name."

	^ name
]

{ #category : 'accessing' }
KafkaProduceRequestTopicProduceData >> name: anObject [

	name := anObject
]

{ #category : 'accessing' }
KafkaProduceRequestTopicProduceData >> partitionData [
	"Each partition to produce to."

	^ partitionData
]

{ #category : 'accessing' }
KafkaProduceRequestTopicProduceData >> partitionData: anObject [

	partitionData := anObject
]

{ #category : 'reading' }
KafkaProduceRequestTopicProduceData >> readFrom: aReader version: version [

	version <= 12 ifTrue: [ name := aReader string ].
	version >= 13 ifTrue: [ topicId := aReader uuid ].
	partitionData := aReader arrayOf: [ KafkaProduceRequestPartitionProduceData readFrom: aReader version: version ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaProduceRequestTopicProduceData >> topicId [
	"The unique topic ID"

	^ topicId
]

{ #category : 'accessing' }
KafkaProduceRequestTopicProduceData >> topicId: anObject [

	topicId := anObject
]

{ #category : 'writing' }
KafkaProduceRequestTopicProduceData >> writeOn: aWriter version: version [

	version <= 12 ifTrue: [ aWriter string: name ].
	version >= 13 ifTrue: [ aWriter uuid: topicId ].
	aWriter array: partitionData do: [ :each | each writeOn: aWriter version: version ].
	self writeTagsOn: aWriter version: version
]
