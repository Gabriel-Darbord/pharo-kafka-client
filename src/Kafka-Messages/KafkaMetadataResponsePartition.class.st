"
I am the part MetadataResponsePartition of KafkaMetadataResponse. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/MetadataResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaMetadataResponsePartition',
	#superclass : 'KafkaStruct',
	#instVars : [
		'errorCode',
		'partitionIndex',
		'leaderId',
		'leaderEpoch',
		'replicaNodes',
		'isrNodes',
		'offlineReplicas'
	],
	#category : 'Kafka-Messages-Metadata',
	#package : 'Kafka-Messages',
	#tag : 'Metadata'
}

{ #category : 'accessing' }
KafkaMetadataResponsePartition >> errorCode [
	"The partition error, or 0 if there was no error."

	^ errorCode
]

{ #category : 'accessing' }
KafkaMetadataResponsePartition >> errorCode: anObject [

	errorCode := anObject
]

{ #category : 'initialization' }
KafkaMetadataResponsePartition >> initialize [

	super initialize.
	errorCode := 0.
	partitionIndex := 0.
	leaderId := 0.
	leaderEpoch := -1.
	replicaNodes := #(  ).
	isrNodes := #(  ).
	offlineReplicas := #(  )
]

{ #category : 'accessing' }
KafkaMetadataResponsePartition >> isrNodes [
	"The set of nodes that are in sync with the leader for this partition."

	^ isrNodes
]

{ #category : 'accessing' }
KafkaMetadataResponsePartition >> isrNodes: anObject [

	isrNodes := anObject
]

{ #category : 'accessing' }
KafkaMetadataResponsePartition >> leaderEpoch [
	"The leader epoch of this partition."

	^ leaderEpoch
]

{ #category : 'accessing' }
KafkaMetadataResponsePartition >> leaderEpoch: anObject [

	leaderEpoch := anObject
]

{ #category : 'accessing' }
KafkaMetadataResponsePartition >> leaderId [
	"The ID of the leader broker."

	^ leaderId
]

{ #category : 'accessing' }
KafkaMetadataResponsePartition >> leaderId: anObject [

	leaderId := anObject
]

{ #category : 'accessing' }
KafkaMetadataResponsePartition >> offlineReplicas [
	"The set of offline replicas of this partition."

	^ offlineReplicas
]

{ #category : 'accessing' }
KafkaMetadataResponsePartition >> offlineReplicas: anObject [

	offlineReplicas := anObject
]

{ #category : 'accessing' }
KafkaMetadataResponsePartition >> partitionIndex [
	"The partition index."

	^ partitionIndex
]

{ #category : 'accessing' }
KafkaMetadataResponsePartition >> partitionIndex: anObject [

	partitionIndex := anObject
]

{ #category : 'reading' }
KafkaMetadataResponsePartition >> readFrom: aReader version: version [

	errorCode := aReader int16.
	partitionIndex := aReader int32.
	leaderId := aReader int32.
	version >= 7 ifTrue: [ leaderEpoch := aReader int32 ].
	replicaNodes := aReader arrayOf: [ aReader int32 ].
	isrNodes := aReader arrayOf: [ aReader int32 ].
	version >= 5 ifTrue: [ offlineReplicas := aReader arrayOf: [ aReader int32 ] ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaMetadataResponsePartition >> replicaNodes [
	"The set of all nodes that host this partition."

	^ replicaNodes
]

{ #category : 'accessing' }
KafkaMetadataResponsePartition >> replicaNodes: anObject [

	replicaNodes := anObject
]

{ #category : 'writing' }
KafkaMetadataResponsePartition >> writeOn: aWriter version: version [

	aWriter int16: errorCode.
	aWriter int32: partitionIndex.
	aWriter int32: leaderId.
	version >= 7 ifTrue: [ aWriter int32: leaderEpoch ].
	aWriter array: replicaNodes do: [ :each | aWriter int32: each ].
	aWriter array: isrNodes do: [ :each | aWriter int32: each ].
	version >= 5 ifTrue: [ aWriter array: offlineReplicas do: [ :each | aWriter int32: each ] ].
	self writeTagsOn: aWriter version: version
]
