"
I am who a producer with transactions is for the brokers. One broker, the coordinator of my transactionalId, keeps the state of my transactions.

When another producer takes the same transactionalId, mine is over: the broker refuses all that I send. So a program that hangs, and comes back after its successor has started, writes nothing.

I need transactions of the second version, which Apache Kafka calls transaction.version 2. There a broker adds a partition to the transaction when the first batch for it comes, and each transaction has an epoch of its own. A batch that comes too late can not slip into the next transaction. A cluster that was made with Apache Kafka 4.0 or later has them.
"
Class {
	#name : 'KafkaTransactionalIdentity',
	#superclass : 'KafkaProducerIdentity',
	#instVars : [
		'transactionalId',
		'timeout'
	],
	#category : 'Kafka-Producer',
	#package : 'Kafka',
	#tag : 'Producer'
}

{ #category : 'private' }
KafkaTransactionalIdentity >> ask: aKafkaRequest [

	^ cluster
		  askCoordinatorOf: transactionalId
		  type: 1
		  request: aKafkaRequest
		  errorCode: [ :answer | answer errorCode ]
]

{ #category : 'private' }
KafkaTransactionalIdentity >> checkVersion [

	| broker level |
	broker := cluster coordinatorOf: transactionalId type: 1.
	level := (cluster connectionTo: broker role: #coordinator) levelOf: 'transaction.version'.
	level < 2 ifTrue: [
		KafkaNotSupported signal: ('Transactions need a cluster with transaction.version 2, and this one has {1}' format: { level }) ]
]

{ #category : 'transactions' }
KafkaTransactionalIdentity >> endWith: isCommit within: aDuration [
	"The broker gives the epoch of the next transaction. To ask twice does no harm, because the epoch of the question says which transaction is meant."

	| request |
	request := KafkaEndTxnRequest new.
	request
		transactionalId: transactionalId;
		producerId: producerId;
		producerEpoch: epoch;
		committed: isCommit.
	self take: (cluster retry: [ self ask: request ] within: aDuration)
]

{ #category : 'testing' }
KafkaTransactionalIdentity >> isTransactional [

	^ true
]

{ #category : 'obtaining' }
KafkaTransactionalIdentity >> obtain [
	"A transaction that a producer with the same name has left open is given up by the broker."

	self checkVersion.
	self take: (self ask: self request)
]

{ #category : 'private' }
KafkaTransactionalIdentity >> request [

	^ super request
		  transactionalId: transactionalId;
		  transactionTimeoutMs: timeout asMilliSeconds;
		  yourself
]

{ #category : 'accessing' }
KafkaTransactionalIdentity >> timeout: aDuration [

	timeout := aDuration
]

{ #category : 'accessing' }
KafkaTransactionalIdentity >> transactionalId [

	^ transactionalId
]

{ #category : 'accessing' }
KafkaTransactionalIdentity >> transactionalId: aString [

	transactionalId := aString
]
