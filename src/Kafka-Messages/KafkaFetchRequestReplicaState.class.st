"
I am the part ReplicaState of KafkaFetchRequest. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/FetchRequest.json. Do not change me by hand.
"
Class {
	#name : 'KafkaFetchRequestReplicaState',
	#superclass : 'KafkaStruct',
	#instVars : [
		'replicaId',
		'replicaEpoch'
	],
	#category : 'Kafka-Messages-Fetch',
	#package : 'Kafka-Messages',
	#tag : 'Fetch'
}

{ #category : 'initialization' }
KafkaFetchRequestReplicaState >> initialize [

	super initialize.
	replicaId := -1.
	replicaEpoch := -1
]

{ #category : 'reading' }
KafkaFetchRequestReplicaState >> readFrom: aReader version: version [

	replicaId := aReader int32.
	replicaEpoch := aReader int64.
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaFetchRequestReplicaState >> replicaEpoch [
	"The epoch of this follower, or -1 if not available."

	^ replicaEpoch
]

{ #category : 'accessing' }
KafkaFetchRequestReplicaState >> replicaEpoch: anObject [

	replicaEpoch := anObject
]

{ #category : 'accessing' }
KafkaFetchRequestReplicaState >> replicaId [
	"The replica ID of the follower, or -1 if this request is from a consumer."

	^ replicaId
]

{ #category : 'accessing' }
KafkaFetchRequestReplicaState >> replicaId: anObject [

	replicaId := anObject
]

{ #category : 'writing' }
KafkaFetchRequestReplicaState >> writeOn: aWriter version: version [

	aWriter int32: replicaId.
	aWriter int64: replicaEpoch.
	self writeTagsOn: aWriter version: version
]
