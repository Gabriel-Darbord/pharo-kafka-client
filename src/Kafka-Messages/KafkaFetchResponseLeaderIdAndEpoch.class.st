"
I am the part LeaderIdAndEpoch of KafkaFetchResponse. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/FetchResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaFetchResponseLeaderIdAndEpoch',
	#superclass : 'KafkaStruct',
	#instVars : [
		'leaderId',
		'leaderEpoch'
	],
	#category : 'Kafka-Messages-Fetch',
	#package : 'Kafka-Messages',
	#tag : 'Fetch'
}

{ #category : 'initialization' }
KafkaFetchResponseLeaderIdAndEpoch >> initialize [

	super initialize.
	leaderId := -1.
	leaderEpoch := -1
]

{ #category : 'accessing' }
KafkaFetchResponseLeaderIdAndEpoch >> leaderEpoch [
	"The latest known leader epoch."

	^ leaderEpoch
]

{ #category : 'accessing' }
KafkaFetchResponseLeaderIdAndEpoch >> leaderEpoch: anObject [

	leaderEpoch := anObject
]

{ #category : 'accessing' }
KafkaFetchResponseLeaderIdAndEpoch >> leaderId [
	"The ID of the current leader or -1 if the leader is unknown."

	^ leaderId
]

{ #category : 'accessing' }
KafkaFetchResponseLeaderIdAndEpoch >> leaderId: anObject [

	leaderId := anObject
]

{ #category : 'reading' }
KafkaFetchResponseLeaderIdAndEpoch >> readFrom: aReader version: version [

	leaderId := aReader int32.
	leaderEpoch := aReader int32.
	self readTagsFrom: aReader version: version
]

{ #category : 'writing' }
KafkaFetchResponseLeaderIdAndEpoch >> writeOn: aWriter version: version [

	aWriter int32: leaderId.
	aWriter int32: leaderEpoch.
	self writeTagsOn: aWriter version: version
]
