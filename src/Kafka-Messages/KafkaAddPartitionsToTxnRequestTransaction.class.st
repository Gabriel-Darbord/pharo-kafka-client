"
I am the part AddPartitionsToTxnTransaction of KafkaAddPartitionsToTxnRequest. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/AddPartitionsToTxnRequest.json. Do not change me by hand.
"
Class {
	#name : 'KafkaAddPartitionsToTxnRequestTransaction',
	#superclass : 'KafkaStruct',
	#instVars : [
		'transactionalId',
		'producerId',
		'producerEpoch',
		'verifyOnly',
		'topics'
	],
	#category : 'Kafka-Messages-AddPartitionsToTxn',
	#package : 'Kafka-Messages',
	#tag : 'AddPartitionsToTxn'
}

{ #category : 'initialization' }
KafkaAddPartitionsToTxnRequestTransaction >> initialize [

	super initialize.
	transactionalId := ''.
	producerId := 0.
	producerEpoch := 0.
	verifyOnly := false.
	topics := #(  )
]

{ #category : 'accessing' }
KafkaAddPartitionsToTxnRequestTransaction >> producerEpoch [
	"Current epoch associated with the producer id."

	^ producerEpoch
]

{ #category : 'accessing' }
KafkaAddPartitionsToTxnRequestTransaction >> producerEpoch: anObject [

	producerEpoch := anObject
]

{ #category : 'accessing' }
KafkaAddPartitionsToTxnRequestTransaction >> producerId [
	"Current producer id in use by the transactional id."

	^ producerId
]

{ #category : 'accessing' }
KafkaAddPartitionsToTxnRequestTransaction >> producerId: anObject [

	producerId := anObject
]

{ #category : 'reading' }
KafkaAddPartitionsToTxnRequestTransaction >> readFrom: aReader version: version [

	transactionalId := aReader string.
	producerId := aReader int64.
	producerEpoch := aReader int16.
	verifyOnly := aReader boolean.
	topics := aReader arrayOf: [ KafkaAddPartitionsToTxnRequestTopic readFrom: aReader version: version ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaAddPartitionsToTxnRequestTransaction >> topics [
	"The partitions to add to the transaction."

	^ topics
]

{ #category : 'accessing' }
KafkaAddPartitionsToTxnRequestTransaction >> topics: anObject [

	topics := anObject
]

{ #category : 'accessing' }
KafkaAddPartitionsToTxnRequestTransaction >> transactionalId [
	"The transactional id corresponding to the transaction."

	^ transactionalId
]

{ #category : 'accessing' }
KafkaAddPartitionsToTxnRequestTransaction >> transactionalId: anObject [

	transactionalId := anObject
]

{ #category : 'accessing' }
KafkaAddPartitionsToTxnRequestTransaction >> verifyOnly [
	"Boolean to signify if we want to check if the partition is in the transaction rather than add it."

	^ verifyOnly
]

{ #category : 'accessing' }
KafkaAddPartitionsToTxnRequestTransaction >> verifyOnly: anObject [

	verifyOnly := anObject
]

{ #category : 'writing' }
KafkaAddPartitionsToTxnRequestTransaction >> writeOn: aWriter version: version [

	aWriter string: transactionalId.
	aWriter int64: producerId.
	aWriter int16: producerEpoch.
	aWriter boolean: verifyOnly.
	aWriter array: topics do: [ :each | each writeOn: aWriter version: version ].
	self writeTagsOn: aWriter version: version
]
