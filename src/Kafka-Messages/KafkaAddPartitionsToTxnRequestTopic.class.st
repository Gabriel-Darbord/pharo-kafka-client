"
I am the part AddPartitionsToTxnTopic of KafkaAddPartitionsToTxnRequest. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/AddPartitionsToTxnRequest.json. Do not change me by hand.
"
Class {
	#name : 'KafkaAddPartitionsToTxnRequestTopic',
	#superclass : 'KafkaStruct',
	#instVars : [
		'name',
		'partitions'
	],
	#category : 'Kafka-Messages-AddPartitionsToTxn',
	#package : 'Kafka-Messages',
	#tag : 'AddPartitionsToTxn'
}

{ #category : 'initialization' }
KafkaAddPartitionsToTxnRequestTopic >> initialize [

	super initialize.
	name := ''.
	partitions := #(  )
]

{ #category : 'accessing' }
KafkaAddPartitionsToTxnRequestTopic >> name [
	"The name of the topic."

	^ name
]

{ #category : 'accessing' }
KafkaAddPartitionsToTxnRequestTopic >> name: anObject [

	name := anObject
]

{ #category : 'accessing' }
KafkaAddPartitionsToTxnRequestTopic >> partitions [
	"The partition indexes to add to the transaction."

	^ partitions
]

{ #category : 'accessing' }
KafkaAddPartitionsToTxnRequestTopic >> partitions: anObject [

	partitions := anObject
]

{ #category : 'reading' }
KafkaAddPartitionsToTxnRequestTopic >> readFrom: aReader version: version [

	name := aReader string.
	partitions := aReader arrayOf: [ aReader int32 ].
	self readTagsFrom: aReader version: version
]

{ #category : 'writing' }
KafkaAddPartitionsToTxnRequestTopic >> writeOn: aWriter version: version [

	aWriter string: name.
	aWriter array: partitions do: [ :each | aWriter int32: each ].
	self writeTagsOn: aWriter version: version
]
