"
I am the part LeaderIdAndEpoch of KafkaProduceResponse. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/ProduceResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaProduceResponseLeaderIdAndEpoch',
	#superclass : 'KafkaStruct',
	#instVars : [
		'leaderId',
		'leaderEpoch'
	],
	#category : 'Kafka-Messages-Produce',
	#package : 'Kafka-Messages',
	#tag : 'Produce'
}

{ #category : 'initialization' }
KafkaProduceResponseLeaderIdAndEpoch >> initialize [

	super initialize.
	leaderId := -1.
	leaderEpoch := -1
]

{ #category : 'accessing' }
KafkaProduceResponseLeaderIdAndEpoch >> leaderEpoch [
	"The latest known leader epoch."

	^ leaderEpoch
]

{ #category : 'accessing' }
KafkaProduceResponseLeaderIdAndEpoch >> leaderEpoch: anObject [

	leaderEpoch := anObject
]

{ #category : 'accessing' }
KafkaProduceResponseLeaderIdAndEpoch >> leaderId [
	"The ID of the current leader or -1 if the leader is unknown."

	^ leaderId
]

{ #category : 'accessing' }
KafkaProduceResponseLeaderIdAndEpoch >> leaderId: anObject [

	leaderId := anObject
]

{ #category : 'reading' }
KafkaProduceResponseLeaderIdAndEpoch >> readFrom: aReader version: version [

	leaderId := aReader int32.
	leaderEpoch := aReader int32.
	self readTagsFrom: aReader version: version
]

{ #category : 'writing' }
KafkaProduceResponseLeaderIdAndEpoch >> writeOn: aWriter version: version [

	aWriter int32: leaderId.
	aWriter int32: leaderEpoch.
	self writeTagsOn: aWriter version: version
]
