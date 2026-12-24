"
I am the part AddPartitionsToTxnResult of KafkaAddPartitionsToTxnResponse. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/AddPartitionsToTxnResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaAddPartitionsToTxnResponseResult',
	#superclass : 'KafkaStruct',
	#instVars : [
		'transactionalId',
		'topicResults'
	],
	#category : 'Kafka-Messages-AddPartitionsToTxn',
	#package : 'Kafka-Messages',
	#tag : 'AddPartitionsToTxn'
}

{ #category : 'initialization' }
KafkaAddPartitionsToTxnResponseResult >> initialize [

	super initialize.
	transactionalId := ''.
	topicResults := #(  )
]

{ #category : 'reading' }
KafkaAddPartitionsToTxnResponseResult >> readFrom: aReader version: version [

	transactionalId := aReader string.
	topicResults := aReader arrayOf: [ KafkaAddPartitionsToTxnResponseTopicResult readFrom: aReader version: version ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaAddPartitionsToTxnResponseResult >> topicResults [
	"The results for each topic."

	^ topicResults
]

{ #category : 'accessing' }
KafkaAddPartitionsToTxnResponseResult >> topicResults: anObject [

	topicResults := anObject
]

{ #category : 'accessing' }
KafkaAddPartitionsToTxnResponseResult >> transactionalId [
	"The transactional id corresponding to the transaction."

	^ transactionalId
]

{ #category : 'accessing' }
KafkaAddPartitionsToTxnResponseResult >> transactionalId: anObject [

	transactionalId := anObject
]

{ #category : 'writing' }
KafkaAddPartitionsToTxnResponseResult >> writeOn: aWriter version: version [

	aWriter string: transactionalId.
	aWriter array: topicResults do: [ :each | each writeOn: aWriter version: version ].
	self writeTagsOn: aWriter version: version
]
