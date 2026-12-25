"
I am the part CreatableTopic of KafkaCreateTopicsRequest. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/CreateTopicsRequest.json. Do not change me by hand.
"
Class {
	#name : 'KafkaCreateTopicsRequestCreatableTopic',
	#superclass : 'KafkaStruct',
	#instVars : [
		'name',
		'numPartitions',
		'replicationFactor',
		'assignments',
		'configs'
	],
	#category : 'Kafka-Messages-CreateTopics',
	#package : 'Kafka-Messages',
	#tag : 'CreateTopics'
}

{ #category : 'accessing' }
KafkaCreateTopicsRequestCreatableTopic >> assignments [
	"The manual partition assignment, or the empty array if we are using automatic assignment."

	^ assignments
]

{ #category : 'accessing' }
KafkaCreateTopicsRequestCreatableTopic >> assignments: anObject [

	assignments := anObject
]

{ #category : 'accessing' }
KafkaCreateTopicsRequestCreatableTopic >> configs [
	"The custom topic configurations to set."

	^ configs
]

{ #category : 'accessing' }
KafkaCreateTopicsRequestCreatableTopic >> configs: anObject [

	configs := anObject
]

{ #category : 'initialization' }
KafkaCreateTopicsRequestCreatableTopic >> initialize [

	super initialize.
	name := ''.
	numPartitions := 0.
	replicationFactor := 0.
	assignments := #(  ).
	configs := #(  )
]

{ #category : 'accessing' }
KafkaCreateTopicsRequestCreatableTopic >> name [
	"The topic name."

	^ name
]

{ #category : 'accessing' }
KafkaCreateTopicsRequestCreatableTopic >> name: anObject [

	name := anObject
]

{ #category : 'accessing' }
KafkaCreateTopicsRequestCreatableTopic >> numPartitions [
	"The number of partitions to create in the topic, or -1 if we are either specifying a manual partition assignment or using the default partitions."

	^ numPartitions
]

{ #category : 'accessing' }
KafkaCreateTopicsRequestCreatableTopic >> numPartitions: anObject [

	numPartitions := anObject
]

{ #category : 'reading' }
KafkaCreateTopicsRequestCreatableTopic >> readFrom: aReader version: version [

	name := aReader string.
	numPartitions := aReader int32.
	replicationFactor := aReader int16.
	assignments := aReader arrayOf: [ KafkaCreateTopicsRequestCreatableReplicaAssignment readFrom: aReader version: version ].
	configs := aReader arrayOf: [ KafkaCreateTopicsRequestCreatableTopicConfig readFrom: aReader version: version ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaCreateTopicsRequestCreatableTopic >> replicationFactor [
	"The number of replicas to create for each partition in the topic, or -1 if we are either specifying a manual partition assignment or using the default replication factor."

	^ replicationFactor
]

{ #category : 'accessing' }
KafkaCreateTopicsRequestCreatableTopic >> replicationFactor: anObject [

	replicationFactor := anObject
]

{ #category : 'writing' }
KafkaCreateTopicsRequestCreatableTopic >> writeOn: aWriter version: version [

	aWriter string: name.
	aWriter int32: numPartitions.
	aWriter int16: replicationFactor.
	aWriter array: assignments do: [ :each | each writeOn: aWriter version: version ].
	aWriter array: configs do: [ :each | each writeOn: aWriter version: version ].
	self writeTagsOn: aWriter version: version
]
