"
I am the part OffsetForLeaderPartition of KafkaOffsetForLeaderEpochRequest. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/OffsetForLeaderEpochRequest.json. Do not change me by hand.
"
Class {
	#name : 'KafkaOffsetForLeaderEpochRequestOffsetForLeaderPartition',
	#superclass : 'KafkaStruct',
	#instVars : [
		'partition',
		'currentLeaderEpoch',
		'leaderEpoch'
	],
	#category : 'Kafka-Messages-OffsetForLeaderEpoch',
	#package : 'Kafka-Messages',
	#tag : 'OffsetForLeaderEpoch'
}

{ #category : 'accessing' }
KafkaOffsetForLeaderEpochRequestOffsetForLeaderPartition >> currentLeaderEpoch [
	"An epoch used to fence consumers/replicas with old metadata. If the epoch provided by the client is larger than the current epoch known to the broker, then the UNKNOWN_LEADER_EPOCH error code will be returned. If the provided epoch is smaller, then the FENCED_LEADER_EPOCH error code will be returned."

	^ currentLeaderEpoch
]

{ #category : 'accessing' }
KafkaOffsetForLeaderEpochRequestOffsetForLeaderPartition >> currentLeaderEpoch: anObject [

	currentLeaderEpoch := anObject
]

{ #category : 'initialization' }
KafkaOffsetForLeaderEpochRequestOffsetForLeaderPartition >> initialize [

	super initialize.
	partition := 0.
	currentLeaderEpoch := -1.
	leaderEpoch := 0
]

{ #category : 'accessing' }
KafkaOffsetForLeaderEpochRequestOffsetForLeaderPartition >> leaderEpoch [
	"The epoch to look up an offset for."

	^ leaderEpoch
]

{ #category : 'accessing' }
KafkaOffsetForLeaderEpochRequestOffsetForLeaderPartition >> leaderEpoch: anObject [

	leaderEpoch := anObject
]

{ #category : 'accessing' }
KafkaOffsetForLeaderEpochRequestOffsetForLeaderPartition >> partition [
	"The partition index."

	^ partition
]

{ #category : 'accessing' }
KafkaOffsetForLeaderEpochRequestOffsetForLeaderPartition >> partition: anObject [

	partition := anObject
]

{ #category : 'reading' }
KafkaOffsetForLeaderEpochRequestOffsetForLeaderPartition >> readFrom: aReader version: version [

	partition := aReader int32.
	currentLeaderEpoch := aReader int32.
	leaderEpoch := aReader int32.
	self readTagsFrom: aReader version: version
]

{ #category : 'writing' }
KafkaOffsetForLeaderEpochRequestOffsetForLeaderPartition >> writeOn: aWriter version: version [

	aWriter int32: partition.
	aWriter int32: currentLeaderEpoch.
	aWriter int32: leaderEpoch.
	self writeTagsOn: aWriter version: version
]
