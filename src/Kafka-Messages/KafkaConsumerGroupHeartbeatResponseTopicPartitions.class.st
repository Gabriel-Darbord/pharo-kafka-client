"
I am the part TopicPartitions of KafkaConsumerGroupHeartbeatResponse. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/ConsumerGroupHeartbeatResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaConsumerGroupHeartbeatResponseTopicPartitions',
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
KafkaConsumerGroupHeartbeatResponseTopicPartitions >> initialize [

	super initialize.
	topicId := UUID nilUUID.
	partitions := #(  )
]

{ #category : 'accessing' }
KafkaConsumerGroupHeartbeatResponseTopicPartitions >> partitions [
	"The partitions."

	^ partitions
]

{ #category : 'accessing' }
KafkaConsumerGroupHeartbeatResponseTopicPartitions >> partitions: anObject [

	partitions := anObject
]

{ #category : 'reading' }
KafkaConsumerGroupHeartbeatResponseTopicPartitions >> readFrom: aReader version: version [

	topicId := aReader uuid.
	partitions := aReader arrayOf: [ aReader int32 ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaConsumerGroupHeartbeatResponseTopicPartitions >> topicId [
	"The topic ID."

	^ topicId
]

{ #category : 'accessing' }
KafkaConsumerGroupHeartbeatResponseTopicPartitions >> topicId: anObject [

	topicId := anObject
]

{ #category : 'writing' }
KafkaConsumerGroupHeartbeatResponseTopicPartitions >> writeOn: aWriter version: version [

	aWriter uuid: topicId.
	aWriter array: partitions do: [ :each | aWriter int32: each ].
	self writeTagsOn: aWriter version: version
]
