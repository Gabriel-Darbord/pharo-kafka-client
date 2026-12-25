"
I am the part TopicPartitions of KafkaConsumerGroupHeartbeatRequest. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/ConsumerGroupHeartbeatRequest.json. Do not change me by hand.
"
Class {
	#name : 'KafkaConsumerGroupHeartbeatRequestTopicPartitions',
	#superclass : 'KafkaStruct',
	#instVars : [
		'topicId',
		'partitions'
	],
	#category : 'Kafka-Messages-ConsumerGroupHeartbeat',
	#package : 'Kafka-Messages',
	#tag : 'ConsumerGroupHeartbeat'
}

{ #category : 'initialization' }
KafkaConsumerGroupHeartbeatRequestTopicPartitions >> initialize [

	super initialize.
	topicId := UUID nilUUID.
	partitions := #(  )
]

{ #category : 'accessing' }
KafkaConsumerGroupHeartbeatRequestTopicPartitions >> partitions [
	"The partitions."

	^ partitions
]

{ #category : 'accessing' }
KafkaConsumerGroupHeartbeatRequestTopicPartitions >> partitions: anObject [

	partitions := anObject
]

{ #category : 'reading' }
KafkaConsumerGroupHeartbeatRequestTopicPartitions >> readFrom: aReader version: version [

	topicId := aReader uuid.
	partitions := aReader arrayOf: [ aReader int32 ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaConsumerGroupHeartbeatRequestTopicPartitions >> topicId [
	"The topic ID."

	^ topicId
]

{ #category : 'accessing' }
KafkaConsumerGroupHeartbeatRequestTopicPartitions >> topicId: anObject [

	topicId := anObject
]

{ #category : 'writing' }
KafkaConsumerGroupHeartbeatRequestTopicPartitions >> writeOn: aWriter version: version [

	aWriter uuid: topicId.
	aWriter array: partitions do: [ :each | aWriter int32: each ].
	self writeTagsOn: aWriter version: version
]
