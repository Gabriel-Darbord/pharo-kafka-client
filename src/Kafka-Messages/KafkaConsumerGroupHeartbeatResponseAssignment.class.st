"
I am the part Assignment of KafkaConsumerGroupHeartbeatResponse. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/ConsumerGroupHeartbeatResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaConsumerGroupHeartbeatResponseAssignment',
	#superclass : 'KafkaStruct',
	#instVars : [
		'topicPartitions'
	],
	#category : 'Kafka-Messages-ConsumerGroupHeartbeat',
	#package : 'Kafka-Messages',
	#tag : 'ConsumerGroupHeartbeat'
}

{ #category : 'initialization' }
KafkaConsumerGroupHeartbeatResponseAssignment >> initialize [

	super initialize.
	topicPartitions := #(  )
]

{ #category : 'reading' }
KafkaConsumerGroupHeartbeatResponseAssignment >> readFrom: aReader version: version [

	topicPartitions := aReader arrayOf: [ KafkaConsumerGroupHeartbeatResponseTopicPartitions readFrom: aReader version: version ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaConsumerGroupHeartbeatResponseAssignment >> topicPartitions [
	"The partitions assigned to the member that can be used immediately."

	^ topicPartitions
]

{ #category : 'accessing' }
KafkaConsumerGroupHeartbeatResponseAssignment >> topicPartitions: anObject [

	topicPartitions := anObject
]

{ #category : 'writing' }
KafkaConsumerGroupHeartbeatResponseAssignment >> writeOn: aWriter version: version [

	aWriter array: topicPartitions do: [ :each | each writeOn: aWriter version: version ].
	self writeTagsOn: aWriter version: version
]
