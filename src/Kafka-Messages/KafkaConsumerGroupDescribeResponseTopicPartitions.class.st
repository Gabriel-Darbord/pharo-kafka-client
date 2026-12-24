"
I am the part TopicPartitions of KafkaConsumerGroupDescribeResponse. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/ConsumerGroupDescribeResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaConsumerGroupDescribeResponseTopicPartitions',
	#superclass : 'KafkaStruct',
	#instVars : [
		'topicId',
		'topicName',
		'partitions'
	],
	#category : 'Kafka-Messages-ConsumerGroupDescribe',
	#package : 'Kafka-Messages',
	#tag : 'ConsumerGroupDescribe'
}

{ #category : 'initialization' }
KafkaConsumerGroupDescribeResponseTopicPartitions >> initialize [

	super initialize.
	topicId := UUID nilUUID.
	topicName := ''.
	partitions := #(  )
]

{ #category : 'accessing' }
KafkaConsumerGroupDescribeResponseTopicPartitions >> partitions [
	"The partitions."

	^ partitions
]

{ #category : 'accessing' }
KafkaConsumerGroupDescribeResponseTopicPartitions >> partitions: anObject [

	partitions := anObject
]

{ #category : 'reading' }
KafkaConsumerGroupDescribeResponseTopicPartitions >> readFrom: aReader version: version [

	topicId := aReader uuid.
	topicName := aReader string.
	partitions := aReader arrayOf: [ aReader int32 ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaConsumerGroupDescribeResponseTopicPartitions >> topicId [
	"The topic ID."

	^ topicId
]

{ #category : 'accessing' }
KafkaConsumerGroupDescribeResponseTopicPartitions >> topicId: anObject [

	topicId := anObject
]

{ #category : 'accessing' }
KafkaConsumerGroupDescribeResponseTopicPartitions >> topicName [
	"The topic name."

	^ topicName
]

{ #category : 'accessing' }
KafkaConsumerGroupDescribeResponseTopicPartitions >> topicName: anObject [

	topicName := anObject
]

{ #category : 'writing' }
KafkaConsumerGroupDescribeResponseTopicPartitions >> writeOn: aWriter version: version [

	aWriter uuid: topicId.
	aWriter string: topicName.
	aWriter array: partitions do: [ :each | aWriter int32: each ].
	self writeTagsOn: aWriter version: version
]
