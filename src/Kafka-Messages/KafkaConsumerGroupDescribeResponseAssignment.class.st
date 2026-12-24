"
I am the part Assignment of KafkaConsumerGroupDescribeResponse. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/ConsumerGroupDescribeResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaConsumerGroupDescribeResponseAssignment',
	#superclass : 'KafkaStruct',
	#instVars : [
		'topicPartitions'
	],
	#category : 'Kafka-Messages-ConsumerGroupDescribe',
	#package : 'Kafka-Messages',
	#tag : 'ConsumerGroupDescribe'
}

{ #category : 'initialization' }
KafkaConsumerGroupDescribeResponseAssignment >> initialize [

	super initialize.
	topicPartitions := #(  )
]

{ #category : 'reading' }
KafkaConsumerGroupDescribeResponseAssignment >> readFrom: aReader version: version [

	topicPartitions := aReader arrayOf: [ KafkaConsumerGroupDescribeResponseTopicPartitions readFrom: aReader version: version ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaConsumerGroupDescribeResponseAssignment >> topicPartitions [
	"The assigned topic-partitions to the member."

	^ topicPartitions
]

{ #category : 'accessing' }
KafkaConsumerGroupDescribeResponseAssignment >> topicPartitions: anObject [

	topicPartitions := anObject
]

{ #category : 'writing' }
KafkaConsumerGroupDescribeResponseAssignment >> writeOn: aWriter version: version [

	aWriter array: topicPartitions do: [ :each | each writeOn: aWriter version: version ].
	self writeTagsOn: aWriter version: version
]
