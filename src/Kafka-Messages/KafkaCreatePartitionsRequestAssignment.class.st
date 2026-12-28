"
I am the part CreatePartitionsAssignment of KafkaCreatePartitionsRequest. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/CreatePartitionsRequest.json. Do not change me by hand.
"
Class {
	#name : 'KafkaCreatePartitionsRequestAssignment',
	#superclass : 'KafkaStruct',
	#instVars : [
		'brokerIds'
	],
	#category : 'Kafka-Messages-CreatePartitions',
	#package : 'Kafka-Messages',
	#tag : 'CreatePartitions'
}

{ #category : 'accessing' }
KafkaCreatePartitionsRequestAssignment >> brokerIds [
	"The assigned broker IDs."

	^ brokerIds
]

{ #category : 'accessing' }
KafkaCreatePartitionsRequestAssignment >> brokerIds: anObject [

	brokerIds := anObject
]

{ #category : 'initialization' }
KafkaCreatePartitionsRequestAssignment >> initialize [

	super initialize.
	brokerIds := #(  )
]

{ #category : 'reading' }
KafkaCreatePartitionsRequestAssignment >> readFrom: aReader version: version [

	brokerIds := aReader arrayOf: [ aReader int32 ].
	self readTagsFrom: aReader version: version
]

{ #category : 'writing' }
KafkaCreatePartitionsRequestAssignment >> writeOn: aWriter version: version [

	aWriter array: brokerIds do: [ :each | aWriter int32: each ].
	self writeTagsOn: aWriter version: version
]
