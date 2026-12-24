"
I am the part TopicPartition of KafkaConsumerProtocolAssignment. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/ConsumerProtocolAssignment.json. Do not change me by hand.
"
Class {
	#name : 'KafkaConsumerProtocolAssignmentTopicPartition',
	#superclass : 'KafkaStruct',
	#instVars : [
		'topic',
		'partitions'
	],
	#category : 'Kafka-Messages-Shared',
	#package : 'Kafka-Messages',
	#tag : 'Shared'
}

{ #category : 'initialization' }
KafkaConsumerProtocolAssignmentTopicPartition >> initialize [

	super initialize.
	topic := ''.
	partitions := #(  )
]

{ #category : 'accessing' }
KafkaConsumerProtocolAssignmentTopicPartition >> partitions [
	"The list of partitions assigned to this consumer."

	^ partitions
]

{ #category : 'accessing' }
KafkaConsumerProtocolAssignmentTopicPartition >> partitions: anObject [

	partitions := anObject
]

{ #category : 'reading' }
KafkaConsumerProtocolAssignmentTopicPartition >> readFrom: aReader version: version [

	topic := aReader string.
	partitions := aReader arrayOf: [ aReader int32 ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaConsumerProtocolAssignmentTopicPartition >> topic [
	"The topic name."

	^ topic
]

{ #category : 'accessing' }
KafkaConsumerProtocolAssignmentTopicPartition >> topic: anObject [

	topic := anObject
]

{ #category : 'writing' }
KafkaConsumerProtocolAssignmentTopicPartition >> writeOn: aWriter version: version [

	aWriter string: topic.
	aWriter array: partitions do: [ :each | aWriter int32: each ].
	self writeTagsOn: aWriter version: version
]
