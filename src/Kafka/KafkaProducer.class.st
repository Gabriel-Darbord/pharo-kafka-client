"
I write records to topics.

```
producer := KafkaProducer on: 'localhost:9092'.
producer send: 'hello' to: 'greetings' key: 'pharo'.
producer flush.
producer close
```

To send does not wait. A KafkaDelivery tells what became of the record, and #flush waits for all of them and signals the first error. Several processes can use me at the same time.

I am idempotent: a record that I send again, because the answer got lost, is still written once, and the records of one partition keep their order.

Change these before the first record:

- acks: #all waits for all the brokers that have a complete copy. 1 waits for the leader only, 0 for nobody. With 1 and 0 I am not idempotent;
- linger: how long a batch waits for more records;
- batchSize: a batch that reaches so many bytes goes at once;
- compression: #none, #gzip, #zstd or #lz4;
- deliveryTimeout: a record that is not confirmed after this time is lost, and its delivery has an error;
- bufferSize: when so many bytes wait for their confirmation, #send:to: waits;
- keyEncoder, valueEncoder: blocks that make bytes, a string or nil of the objects that I get;
- transactionalId: a name that no other producer has now. See #inTransaction:.
"
Class {
	#name : 'KafkaProducer',
	#superclass : 'Object',
	#instVars : [
		'cluster',
		'guard',
		'sender',
		'transacting',
		'isTransacting',
		'isClosed',
		'acks',
		'linger',
		'batchSize',
		'codec',
		'deliveryTimeout',
		'bufferSize',
		'keyEncoder',
		'valueEncoder',
		'transactionalId',
		'transactionTimeout'
	],
	#category : 'Kafka-Producer',
	#package : 'Kafka',
	#tag : 'Producer'
}

{ #category : 'instance creation' }
KafkaProducer class >> on: aString [
	"The brokers, as in 'localhost:9092, localhost:9093'."

	^ self new
		  setCluster: (KafkaCluster on: aString);
		  yourself
]

{ #category : 'closing' }
KafkaProducer >> abandon [
	"Closes me without a word to the brokers: the connections belong to a Pharo that has ended. What was not confirmed counts as lost here."

	self closeBecause: 'The producer was closed when the image was started again'
]

{ #category : 'accessing' }
KafkaProducer >> acks [
	"As the protocol says it: -1 for all."

	^ acks
]

{ #category : 'accessing' }
KafkaProducer >> acks: anObject [
	"#all, 1 or 0."

	| number |
	number := anObject = #all
		          ifTrue: [ -1 ]
		          ifFalse: [ anObject ].
	(#( -1 0 1 ) includes: number) ifFalse: [ KafkaNotSupported signal: 'acks is #all, 1 or 0, and not ' , anObject printString ].
	acks := number
]

{ #category : 'accessing' }
KafkaProducer >> batchSize [

	^ batchSize
]

{ #category : 'accessing' }
KafkaProducer >> batchSize: anInteger [

	batchSize := anInteger
]

{ #category : 'accessing' }
KafkaProducer >> bufferSize [

	^ bufferSize
]

{ #category : 'accessing' }
KafkaProducer >> bufferSize: anInteger [

	bufferSize := anInteger
]

{ #category : 'closing' }
KafkaProducer >> close [
	"Sends what is left first, and signals the error when some of it is lost. I am closed in any case."

	isClosed ifTrue: [ ^ self ].
	[ self flush ] ensure: [ self closeBecause: 'The producer was closed' ]
]

{ #category : 'private' }
KafkaProducer >> closeBecause: aString [

	guard critical: [ isClosed := true ].
	KafkaOpenClients remove: self.
	sender ifNotNil: [ sender stopBecause: (KafkaClosed new messageText: aString) ].
	cluster close
]

{ #category : 'closing' }
KafkaProducer >> closesLast [
	"See KafkaOpenClients."

	^ true
]

{ #category : 'accessing' }
KafkaProducer >> cluster [

	^ cluster
]

{ #category : 'accessing' }
KafkaProducer >> codec [

	^ codec
]

{ #category : 'transactions' }
KafkaProducer >> commitOffsetsOf: aKafkaConsumer [
	"In the block of #inTransaction:. What the consumer has read counts for its group when the transaction is committed, and not when it is given up. So a record is read and its results are written once, or nothing of it is seen.

The consumer has a group, #commitsAlone: false and #readsCommitted: true. After a transaction that was given up, #seekToCommitted takes it back."

	isTransacting ifFalse: [ KafkaError signal: 'Offsets are committed by a producer in the block of #inTransaction:' ].
	aKafkaConsumer commitThrough: self sender
]

{ #category : 'accessing' }
KafkaProducer >> compression: aSymbol [
	"#none, #gzip, and with the packages for them #zstd and #lz4."

	codec := KafkaCodec named: aSymbol
]

{ #category : 'private' }
KafkaProducer >> deliver: aKafkaRecord [

	| topic |
	topic := self topicNamed: aKafkaRecord topic.
	aKafkaRecord partition ifNotNil: [ :index | topic partitionAt: index ].
	^ self sender add: (self encode: aKafkaRecord) to: topic
]

{ #category : 'accessing' }
KafkaProducer >> deliveryTimeout [

	^ deliveryTimeout
]

{ #category : 'accessing' }
KafkaProducer >> deliveryTimeout: aDuration [

	deliveryTimeout := aDuration
]

{ #category : 'private' }
KafkaProducer >> encode: aKafkaRecord [
	"A record with bytes. The one of the user stays as it is."

	^ KafkaRecord new
		  key: (keyEncoder value: aKafkaRecord key) asKafkaBytes;
		  value: (valueEncoder value: aKafkaRecord value) asKafkaBytes;
		  headers: (aKafkaRecord headers collect: [ :each | each key -> each value asKafkaBytes ]);
		  timestamp: (self timestampOf: aKafkaRecord);
		  partition: aKafkaRecord partition;
		  yourself
]

{ #category : 'sending' }
KafkaProducer >> flush [
	"Waits until all that was sent is confirmed or lost, and signals the first error since the last time."

	sender ifNotNil: [ sender flush ]
]

{ #category : 'transactions' }
KafkaProducer >> inTransaction: aBlock [
	"All the records that the block sends can be read, or none of them. A consumer has to say #readsCommitted: true to see it so.

When an error leaves the block, or anything else that leaves it before its end, the transaction is given up. When a record is lost, it is given up too, and I signal the error, also when the block has caught it already. Answers the value of the block."

	transactionalId ifNil: [ KafkaError signal: 'A producer needs a transactionalId for transactions' ].
	^ transacting critical: [
			  | result |
			  isTransacting ifTrue: [ KafkaError signal: 'A transaction can not be in another one' ].
			  self sender beginTransaction.
			  isTransacting := true.
			  [
				  [
					  result := aBlock value.
					  self sender
						  flush;
						  signalTransactionError ] ifCurtailed: [ self sender abortTransaction ].
				  self sender commitTransaction ] ensure: [ isTransacting := false ].
			  result ]
]

{ #category : 'initialization' }
KafkaProducer >> initialize [

	super initialize.
	guard := Semaphore forMutualExclusion.
	transacting := Mutex new.
	isTransacting := false.
	isClosed := false.
	acks := -1.
	linger := 5 milliSeconds.
	batchSize := 16 * 1024.
	codec := KafkaCodec named: #none.
	deliveryTimeout := 2 minutes.
	bufferSize := 32 * 1024 * 1024.
	keyEncoder := [ :key | key ].
	valueEncoder := [ :value | value ].
	transactionTimeout := 1 minute
]

{ #category : 'testing' }
KafkaProducer >> isClosed [

	^ isClosed
]

{ #category : 'testing' }
KafkaProducer >> isIdempotent [

	^ acks = -1
]

{ #category : 'accessing' }
KafkaProducer >> keyEncoder: aBlock [
	"It gets each key, and answers bytes, a string or nil."

	keyEncoder := aBlock
]

{ #category : 'accessing' }
KafkaProducer >> linger [

	^ linger
]

{ #category : 'accessing' }
KafkaProducer >> linger: aDuration [

	linger := aDuration
]

{ #category : 'private' }
KafkaProducer >> newIdentity [

	transactionalId ifNil: [ ^ KafkaProducerIdentity in: cluster ].
	self isIdempotent ifFalse: [ KafkaError signal: 'A transaction needs acks: #all' ].
	^ (KafkaTransactionalIdentity in: cluster)
		  transactionalId: transactionalId;
		  timeout: transactionTimeout;
		  yourself
]

{ #category : 'closing' }
KafkaProducer >> prepareToQuit [
	"See KafkaOpenClients."

	self flush
]

{ #category : 'printing' }
KafkaProducer >> printOn: aStream [

	super printOn: aStream.
	aStream nextPutAll: ' to '.
	cluster settings brokers do: [ :each | aStream nextPutAll: each address ] separatedBy: [ aStream nextPutAll: ', ' ].
	isClosed ifTrue: [ aStream nextPutAll: ', closed' ]
]

{ #category : 'sending' }
KafkaProducer >> send: anObject to: aTopicName [
	"Answers a KafkaDelivery. Records without a key are spread over the partitions."

	^ self send: anObject to: aTopicName key: nil
]

{ #category : 'sending' }
KafkaProducer >> send: anObject to: aTopicName key: anotherObject [
	"Answers a KafkaDelivery. Records with the same key go to the same partition, and keep their order."

	^ self sendRecord: ((KafkaRecord to: aTopicName value: anObject)
			   key: anotherObject;
			   yourself)
]

{ #category : 'sending' }
KafkaProducer >> sendRecord: aKafkaRecord [
	"Answers a KafkaDelivery. The record may have headers, a time, and a partition of its own."

	isTransacting ifTrue: [ ^ self sender inTransactionDo: [ self deliver: aKafkaRecord ] ].
	transactionalId ifNotNil: [ KafkaError signal: 'A producer with a transactionalId sends in #inTransaction: only' ].
	^ self deliver: aKafkaRecord
]

{ #category : 'private' }
KafkaProducer >> sender [

	^ sender ifNil: [
			  guard critical: [
					  isClosed ifTrue: [ KafkaClosed signal: 'The producer was closed' ].
					  sender ifNil: [
							  KafkaOpenClients add: self.
							  sender := (KafkaSender for: self identity: self newIdentity)
								            start;
								            yourself ] ] ]
]

{ #category : 'initialization' }
KafkaProducer >> setCluster: aKafkaCluster [

	cluster := aKafkaCluster.
	cluster mayCreateTopics: true
]

{ #category : 'accessing' }
KafkaProducer >> settings [

	^ cluster settings
]

{ #category : 'private' }
KafkaProducer >> timestampOf: aKafkaRecord [
	"Now, when it has none. A wrong one is refused here, where the user sees which record it is."

	| timestamp |
	timestamp := aKafkaRecord timestamp ifNil: [ ^ KafkaRecord now ].
	(timestamp isInteger and: [ timestamp between: 0 and: 16r7FFFFFFFFFFFFFFF ]) ifFalse: [
		KafkaUnwritableValue signal:
			'The timestamp of a record is a number of milliseconds since 1970, and not ' , timestamp printString ].
	^ timestamp
]

{ #category : 'private' }
KafkaProducer >> topicNamed: aString [
	"Metadata that is old is good enough here. My sender asks for newer."

	cluster knownMetadata topics at: aString ifPresent: [ :topic | topic errorCode = 0 ifTrue: [ ^ topic ] ].
	^ cluster topicNamed: aString
]

{ #category : 'accessing' }
KafkaProducer >> transactionTimeout: aDuration [
	"The broker gives up a transaction that takes longer."

	transactionTimeout := aDuration
]

{ #category : 'accessing' }
KafkaProducer >> transactionalId [

	^ transactionalId
]

{ #category : 'accessing' }
KafkaProducer >> transactionalId: aString [

	transactionalId := aString
]

{ #category : 'accessing' }
KafkaProducer >> valueEncoder: aBlock [
	"It gets each value, and answers bytes, a string or nil."

	valueEncoder := aBlock
]
