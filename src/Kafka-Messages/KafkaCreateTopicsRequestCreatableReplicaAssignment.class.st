"
I am the part CreatableReplicaAssignment of KafkaCreateTopicsRequest. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/CreateTopicsRequest.json. Do not change me by hand.
"
Class {
	#name : 'KafkaCreateTopicsRequestCreatableReplicaAssignment',
	#superclass : 'KafkaStruct',
	#instVars : [
		'partitionIndex',
		'brokerIds'
	],
	#category : 'Kafka-Messages-CreateTopics',
	#package : 'Kafka-Messages',
	#tag : 'CreateTopics'
}

{ #category : 'accessing' }
KafkaCreateTopicsRequestCreatableReplicaAssignment >> brokerIds [
	"The brokers to place the partition on."

	^ brokerIds
]

{ #category : 'accessing' }
KafkaCreateTopicsRequestCreatableReplicaAssignment >> brokerIds: anObject [

	brokerIds := anObject
]

{ #category : 'initialization' }
KafkaCreateTopicsRequestCreatableReplicaAssignment >> initialize [

	super initialize.
	partitionIndex := 0.
	brokerIds := #(  )
]

{ #category : 'accessing' }
KafkaCreateTopicsRequestCreatableReplicaAssignment >> partitionIndex [
	"The partition index."

	^ partitionIndex
]

{ #category : 'accessing' }
KafkaCreateTopicsRequestCreatableReplicaAssignment >> partitionIndex: anObject [

	partitionIndex := anObject
]

{ #category : 'reading' }
KafkaCreateTopicsRequestCreatableReplicaAssignment >> readFrom: aReader version: version [

	partitionIndex := aReader int32.
	brokerIds := aReader arrayOf: [ aReader int32 ].
	self readTagsFrom: aReader version: version
]

{ #category : 'writing' }
KafkaCreateTopicsRequestCreatableReplicaAssignment >> writeOn: aWriter version: version [

	aWriter int32: partitionIndex.
	aWriter array: brokerIds do: [ :each | aWriter int32: each ].
	self writeTagsOn: aWriter version: version
]
