"
I am the message AddPartitionsToTxnRequest of Apache Kafka, in the versions 0-5.

```
bytes := KafkaAddPartitionsToTxnRequest new bytesInVersion: 5.
KafkaAddPartitionsToTxnRequest fromBytes: bytes version: 5
```

KafkaCodeGenerator wrote me from protocol/messages/AddPartitionsToTxnRequest.json. Do not change me by hand.
"
Class {
	#name : 'KafkaAddPartitionsToTxnRequest',
	#superclass : 'KafkaRequest',
	#instVars : [
		'transactions',
		'v3AndBelowTransactionalId',
		'v3AndBelowProducerId',
		'v3AndBelowProducerEpoch',
		'v3AndBelowTopics'
	],
	#category : 'Kafka-Messages-AddPartitionsToTxn',
	#package : 'Kafka-Messages',
	#tag : 'AddPartitionsToTxn'
}

{ #category : 'accessing' }
KafkaAddPartitionsToTxnRequest class >> apiKey [

	^ 24
]

{ #category : 'versions' }
KafkaAddPartitionsToTxnRequest class >> newestVersion [

	^ 5
]

{ #category : 'versions' }
KafkaAddPartitionsToTxnRequest class >> oldestFlexibleVersion [

	^ 3
]

{ #category : 'versions' }
KafkaAddPartitionsToTxnRequest class >> oldestVersion [

	^ 0
]

{ #category : 'accessing' }
KafkaAddPartitionsToTxnRequest class >> responseClass [

	^ KafkaAddPartitionsToTxnResponse
]

{ #category : 'initialization' }
KafkaAddPartitionsToTxnRequest >> initialize [

	super initialize.
	transactions := #(  ).
	v3AndBelowTransactionalId := ''.
	v3AndBelowProducerId := 0.
	v3AndBelowProducerEpoch := 0.
	v3AndBelowTopics := #(  )
]

{ #category : 'reading' }
KafkaAddPartitionsToTxnRequest >> readFrom: aReader version: version [

	version >= 4 ifTrue: [ transactions := aReader arrayOf: [ KafkaAddPartitionsToTxnRequestTransaction readFrom: aReader version: version ] ].
	version <= 3 ifTrue: [ v3AndBelowTransactionalId := aReader string ].
	version <= 3 ifTrue: [ v3AndBelowProducerId := aReader int64 ].
	version <= 3 ifTrue: [ v3AndBelowProducerEpoch := aReader int16 ].
	version <= 3 ifTrue: [ v3AndBelowTopics := aReader arrayOf: [ KafkaAddPartitionsToTxnRequestTopic readFrom: aReader version: version ] ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaAddPartitionsToTxnRequest >> transactions [
	"List of transactions to add partitions to."

	^ transactions
]

{ #category : 'accessing' }
KafkaAddPartitionsToTxnRequest >> transactions: anObject [

	transactions := anObject
]

{ #category : 'accessing' }
KafkaAddPartitionsToTxnRequest >> v3AndBelowProducerEpoch [
	"Current epoch associated with the producer id."

	^ v3AndBelowProducerEpoch
]

{ #category : 'accessing' }
KafkaAddPartitionsToTxnRequest >> v3AndBelowProducerEpoch: anObject [

	v3AndBelowProducerEpoch := anObject
]

{ #category : 'accessing' }
KafkaAddPartitionsToTxnRequest >> v3AndBelowProducerId [
	"Current producer id in use by the transactional id."

	^ v3AndBelowProducerId
]

{ #category : 'accessing' }
KafkaAddPartitionsToTxnRequest >> v3AndBelowProducerId: anObject [

	v3AndBelowProducerId := anObject
]

{ #category : 'accessing' }
KafkaAddPartitionsToTxnRequest >> v3AndBelowTopics [
	"The partitions to add to the transaction."

	^ v3AndBelowTopics
]

{ #category : 'accessing' }
KafkaAddPartitionsToTxnRequest >> v3AndBelowTopics: anObject [

	v3AndBelowTopics := anObject
]

{ #category : 'accessing' }
KafkaAddPartitionsToTxnRequest >> v3AndBelowTransactionalId [
	"The transactional id corresponding to the transaction."

	^ v3AndBelowTransactionalId
]

{ #category : 'accessing' }
KafkaAddPartitionsToTxnRequest >> v3AndBelowTransactionalId: anObject [

	v3AndBelowTransactionalId := anObject
]

{ #category : 'writing' }
KafkaAddPartitionsToTxnRequest >> writeOn: aWriter version: version [

	version >= 4
		ifTrue: [ aWriter array: transactions do: [ :each | each writeOn: aWriter version: version ] ]
		ifFalse: [ transactions isEmpty ifFalse: [ self refuse: 'transactions' version: version ] ].
	version <= 3
		ifTrue: [ aWriter string: v3AndBelowTransactionalId ]
		ifFalse: [ v3AndBelowTransactionalId = '' ifFalse: [ self refuse: 'v3AndBelowTransactionalId' version: version ] ].
	version <= 3
		ifTrue: [ aWriter int64: v3AndBelowProducerId ]
		ifFalse: [ v3AndBelowProducerId = 0 ifFalse: [ self refuse: 'v3AndBelowProducerId' version: version ] ].
	version <= 3
		ifTrue: [ aWriter int16: v3AndBelowProducerEpoch ]
		ifFalse: [ v3AndBelowProducerEpoch = 0 ifFalse: [ self refuse: 'v3AndBelowProducerEpoch' version: version ] ].
	version <= 3
		ifTrue: [ aWriter array: v3AndBelowTopics do: [ :each | each writeOn: aWriter version: version ] ]
		ifFalse: [ v3AndBelowTopics isEmpty ifFalse: [ self refuse: 'v3AndBelowTopics' version: version ] ].
	self writeTagsOn: aWriter version: version
]
