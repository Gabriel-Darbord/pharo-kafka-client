"
I am who an idempotent producer is for the brokers: a number that one of them gives, and an epoch.

The broker remembers the last batches of each producer in each partition. So it notices a batch that comes a second time, and answers as if it were the first time.

When the numbers of the records have to begin again at 0, the producer takes the next epoch.
"
Class {
	#name : 'KafkaProducerIdentity',
	#superclass : 'Object',
	#instVars : [
		'cluster',
		'producerId',
		'epoch'
	],
	#category : 'Kafka-Producer',
	#package : 'Kafka',
	#tag : 'Producer'
}

{ #category : 'instance creation' }
KafkaProducerIdentity class >> in: aKafkaCluster [

	^ self new
		  setCluster: aKafkaCluster;
		  yourself
]

{ #category : 'accessing' }
KafkaProducerIdentity >> epoch [

	^ epoch
]

{ #category : 'testing' }
KafkaProducerIdentity >> isKnown [

	^ producerId isNotNil
]

{ #category : 'testing' }
KafkaProducerIdentity >> isTransactional [

	^ false
]

{ #category : 'obtaining' }
KafkaProducerIdentity >> obtain [
	"Asks a broker once."

	self take: (cluster askAnyBroker: self request)
]

{ #category : 'accessing' }
KafkaProducerIdentity >> producerId [

	^ producerId
]

{ #category : 'private' }
KafkaProducerIdentity >> request [

	| request |
	request := KafkaInitProducerIdRequest new.
	^ request
		  transactionalId: nil;
		  transactionTimeoutMs: 16r7FFFFFFF;
		  yourself
]

{ #category : 'initialization' }
KafkaProducerIdentity >> setCluster: aKafkaCluster [

	cluster := aKafkaCluster
]

{ #category : 'private' }
KafkaProducerIdentity >> take: aResponse [
	"Both the answer to the first question and the end of a transaction give them."

	KafkaServerError signalCode: aResponse errorCode.
	producerId := aResponse producerId.
	epoch := aResponse producerEpoch
]

{ #category : 'numbering' }
KafkaProducerIdentity >> takeNextEpoch [
	"It has 16 bits. After the last one I need another number, and am not known until then."

	epoch = 16r7FFF
		ifTrue: [ producerId := nil ]
		ifFalse: [ epoch := epoch + 1 ]
]

{ #category : 'accessing' }
KafkaProducerIdentity >> transactionalId [

	^ nil
]
