"
I send the batches of a KafkaProducer, in a process of my own.

Each time that I wake up, I look at the KafkaPartitionQueue of each partition, take the batches that may go, and send one request to each broker that leads some of these partitions.

When an answer comes, the process that reads the connection tells me. I decide what to do with each batch: it is done, it goes back to its queue, or it is lost for good.

- queues: from the name of a topic to a dictionary, from the number of a partition to its KafkaPartitionQueue;
- room: signaled when a batch is finished, for those who wait because bufferedSize is too large;
- flushes: how many calls of #flush wait now. Then no batch waits for more records;
- identity: who I am for the brokers;
- firstLostError: of the first batch that was lost since the last #flush;
- hasSent: whether the transaction of now has something that the broker must commit or give up;
- isAborting: while a transaction is given up, nothing is sent again.
"
Class {
	#name : 'KafkaSender',
	#superclass : 'KafkaLeaderClient',
	#instVars : [
		'producer',
		'partitioner',
		'queues',
		'room',
		'bufferedSize',
		'flushes',
		'firstLostError',
		'identity',
		'isAborting',
		'hasSent'
	],
	#category : 'Kafka-Producer',
	#package : 'Kafka',
	#tag : 'Producer'
}

{ #category : 'instance creation' }
KafkaSender class >> for: aKafkaProducer identity: aKafkaProducerIdentity [

	^ self new
		  setProducer: aKafkaProducer identity: aKafkaProducerIdentity;
		  yourself
]

{ #category : 'transactions' }
KafkaSender >> abortTransaction [
	"What was not sent yet is not sent any more. I wait for the answers that are still to come."

	| lost left |
	guard critical: [
			isAborting := true.
			lost := self removeBatches: [ :queue | queue notOnTheirWay ].
			left := self partitionStates flatCollect: [ :queue | queue unfinished ] ].
	lost do: [ :each |
		self lose: each because: (KafkaAborted new messageText: 'The transaction was given up before the record was sent') ].
	left do: [ :each | each promise isDoneWithin: cluster settings requestTimeout * 2 ].
	[ self endTransactionWith: false ] ensure: [
			isAborting := false.
			firstLostError := nil ]
]

{ #category : 'adding' }
KafkaSender >> add: aKafkaRecord to: aKafkaTopic [
	"The key, the value and the headers are bytes. Answers a KafkaDelivery. Waits when there is no room."

	| size delivery isNew |
	size := self sizeOf: aKafkaRecord.
	self waitForRoom.
	guard critical: [
			| batch |
			failure ifNotNil: [ failure copy signal ].
			batch := self openBatchFor: aKafkaRecord in: aKafkaTopic size: size.
			(isNew := batch isNil) ifTrue: [ batch := self newBatchFor: aKafkaRecord in: aKafkaTopic ].
			bufferedSize := bufferedSize - batch size.
			delivery := batch
				            key: aKafkaRecord key
				            value: aKafkaRecord value
				            headers: aKafkaRecord headers
				            timestamp: aKafkaRecord timestamp.
			bufferedSize := bufferedSize + batch size ].
	isNew ifTrue: [ wakeup signal ].
	^ delivery
]

{ #category : 'answers' }
KafkaSender >> answerFor: aKafkaPartitionQueue to: aProduceRequest in: aProduceResponseOrNil [
	"A promise that is done, with the offset of the first record or an error. The offset is -1 when the broker does not tell it. New versions name a topic by its id, old ones by its name."

	| asked |
	aProduceResponseOrNil ifNil: [ ^ KafkaPromise value: -1 ].
	asked := aProduceRequest topicData detect: [ :each | each name = aKafkaPartitionQueue topic ].
	aProduceResponseOrNil responses do: [ :topic |
			(topic name = asked name or: [ topic topicId = asked topicId ]) ifTrue: [
				topic partitionResponses do: [ :each | each index = aKafkaPartitionQueue partition ifTrue: [ ^ self answerIn: each ] ] ] ].
	^ KafkaPromise failed:
		  (KafkaDamagedData new messageText: 'The answer of the broker says nothing about ' , aKafkaPartitionQueue topic)
]

{ #category : 'answers' }
KafkaSender >> answerIn: aPartitionProduceResponse [
	"DUPLICATE_SEQUENCE_NUMBER means that the broker has the batch already."

	^ (#( 0 46 ) includes: aPartitionProduceResponse errorCode)
		  ifTrue: [ KafkaPromise value: aPartitionProduceResponse baseOffset ]
		  ifFalse: [
		  KafkaPromise failed: (KafkaServerError code: aPartitionProduceResponse errorCode text: aPartitionProduceResponse errorMessage) ]
]

{ #category : 'numbering' }
KafkaSender >> beginAgain: aKafkaPartitionQueue [

	identity takeNextEpoch.
	identity isKnown ifTrue: [ self number: aKafkaPartitionQueue ]
]

{ #category : 'transactions' }
KafkaSender >> beginTransaction [

	failure ifNotNil: [ failure copy signal ].
	firstLostError := nil.
	hasSent := false.
	identity isKnown ifFalse: [ cluster retry: [ identity obtain ] within: producer deliveryTimeout ]
]

{ #category : 'accessing' }
KafkaSender >> bufferedSize [
	"How many bytes of records wait for their confirmation."

	^ bufferedSize
]

{ #category : 'transactions' }
KafkaSender >> commitOffsets: aBlock of: groupId [
	"The block answers the request, a new one for each try. When it fails, the transaction can not be committed."

	hasSent := true.
	[
		cluster
			retry: [
					| request |
					request := aBlock value.
					request
						transactionalId: identity transactionalId;
						producerId: identity producerId;
						producerEpoch: identity epoch.
					cluster
						askCoordinatorOf: groupId
						type: 0
						request: request
						errorCode: [ :answer | KafkaConsumedOffsets firstErrorIn: answer ] ]
			within: producer deliveryTimeout ]
		on: KafkaError
		do: [ :error |
				guard critical: [ firstLostError ifNil: [ firstLostError := error ] ].
				error pass ]
]

{ #category : 'transactions' }
KafkaSender >> commitTransaction [
	"All is confirmed already."

	self endTransactionWith: true
]

{ #category : 'sending' }
KafkaSender >> dataFor: aPair [

	^ KafkaProduceRequestPartitionProduceData new
		  index: aPair key partition;
		  records: aPair value bytes;
		  yourself
]

{ #category : 'transactions' }
KafkaSender >> endTransactionWith: isCommit [
	"When the broker does not say how it ended, nobody knows it here. Then I stop, and the next producer with the same transactionalId finds a clean state."

	(hasSent and: [ failure isNil ]) ifTrue: [
			[ identity endWith: isCommit within: producer deliveryTimeout ]
				on: KafkaError
				do: [ :error |
						self stopBecause: error.
						error pass ] ].
	hasSent := false.
	guard critical: [ self partitionStates do: [ :each | each forgetNumbers ] ]
]

{ #category : 'private' }
KafkaSender >> finish: aKafkaProducerBatch of: aKafkaPartitionQueue [
	"It is confirmed or lost, and its room is free."

	aKafkaPartitionQueue remove: aKafkaProducerBatch.
	bufferedSize := bufferedSize - aKafkaProducerBatch size.
	room signal
]

{ #category : 'flushing' }
KafkaSender >> flush [
	"Waits until there is an answer for all that was sent until now. Signals the first error since the last time."

	| all |
	all := guard critical: [
			       flushes := flushes + 1.
			       self partitionStates flatCollect: [ :each | each unfinished ] ].
	[
		wakeup signal.
		all do: [ :each | each promise waitUntilDone ] ] ensure: [ guard critical: [ flushes := flushes - 1 ] ].
	self signalLostError
]

{ #category : 'accessing' }
KafkaSender >> identity [

	^ identity
]

{ #category : 'initialization' }
KafkaSender >> initialize [

	super initialize.
	partitioner := KafkaPartitioner new.
	queues := Dictionary new.
	room := Semaphore new.
	bufferedSize := 0.
	flushes := 0.
	isAborting := false.
	hasSent := false
]

{ #category : 'answers' }
KafkaSender >> isOutOfOrder: aKafkaError of: aKafkaProducerBatch in: aKafkaPartitionQueue [
	"OUT_OF_ORDER_SEQUENCE_NUMBER or UNKNOWN_PRODUCER_ID: the broker has not the batch before this one. When there is no such batch, there is a gap in the numbers. A transaction with a gap can not go on. See the comment of KafkaPartitionQueue."

	(producer isIdempotent and: [
		 isAborting not and: [ aKafkaError class = KafkaServerError and: [ #( 45 59 ) includes: aKafkaError code ] ] ]) ifFalse: [
		^ false ].
	(aKafkaPartitionQueue isLowest: aKafkaProducerBatch) ifTrue: [
			identity isTransactional ifTrue: [ ^ false ].
			aKafkaPartitionQueue beginAgainWithNewEpoch ].
	^ true
]

{ #category : 'private' }
KafkaSender >> limitInFlight [
	"The broker remembers the last five batches of each partition. Without numbers, a batch that is sent again could come after the next one."

	^ producer isIdempotent
		  ifTrue: [ 5 ]
		  ifFalse: [ 1 ]
]

{ #category : 'private' }
KafkaSender >> linger [

	^ flushes > 0
		  ifTrue: [ 0 ]
		  ifFalse: [ producer linger asMilliSeconds ]
]

{ #category : 'private' }
KafkaSender >> lose: aKafkaProducerBatch because: aKafkaError [

	guard critical: [ firstLostError ifNil: [ firstLostError := aKafkaError ] ].
	aKafkaProducerBatch promise fail: aKafkaError
]

{ #category : 'private' }
KafkaSender >> loseOldBatches [
	"A batch that could not be sent for a long time is lost."

	| limit lost |
	limit := Time millisecondClockValue - producer deliveryTimeout asMilliSeconds.
	lost := guard critical: [ self removeBatches: [ :queue | queue batchesOlderThan: limit ] ].
	lost do: [ :each |
			self
				lose: each
				because:
					(KafkaTimeout new messageText: ('The records for {1}-{2} were not confirmed within {3}. The last error was: {4}' format: {
								  each topic.
								  each partition.
								  producer deliveryTimeout humanReadablePrintString.
								  (each lastError ifNil: [ 'no leader was found' ] ifNotNil: [ :error | error messageText ]) })) ]
]

{ #category : 'private' }
KafkaSender >> maximumRequestSize [

	^ 1024 * 1024
]

{ #category : 'numbering' }
KafkaSender >> needsIdentity [

	^ producer isIdempotent and: [ identity isKnown not ]
]

{ #category : 'private' }
KafkaSender >> newBatchFor: aKafkaRecord in: aKafkaTopic [

	| queue batch |
	queue := self queueFor: aKafkaRecord in: aKafkaTopic.
	batch := KafkaProducerBatch topic: aKafkaTopic name partition: queue partition codec: producer codec.
	queue add: batch.
	^ batch
]

{ #category : 'private' }
KafkaSender >> noteError: aKafkaError for: aKafkaPartitionQueue [

	aKafkaPartitionQueue unfinished do: [ :each | each lastError: aKafkaError ]
]

{ #category : 'numbering' }
KafkaSender >> number: aKafkaPartitionQueue [

	aKafkaPartitionQueue startWithProducerId: identity producerId epoch: identity epoch transactional: identity isTransactional
]

{ #category : 'numbering' }
KafkaSender >> obtainIdentity [
	"When no broker answers I try again until the batches are too old."

	[ identity obtain ]
		on: KafkaError
		do: [ :error |
				error isRetriable ifFalse: [ error pass ].
				guard critical: [ self partitionStates do: [ :queue | queue unfinished do: [ :each | each lastError: error ] ] ].
				cluster settings firstRetryDelay wait ]
]

{ #category : 'private' }
KafkaSender >> openBatchFor: aKafkaRecord in: aKafkaTopic size: size [
	"nil when there is none with enough room. Then a record without a key may go to another partition."

	| queue batch |
	queue := self queueFor: aKafkaRecord in: aKafkaTopic.
	(batch := queue openBatchFor: size limit: producer batchSize) ifNotNil: [ ^ batch ].
	(aKafkaRecord key isNil and: [ aKafkaRecord partition isNil and: [ queue hasWork ] ]) ifFalse: [ ^ nil ].
	partitioner forgetChoiceIn: aKafkaTopic name.
	^ (self queueFor: aKafkaRecord in: aKafkaTopic) openBatchFor: size limit: producer batchSize
]

{ #category : 'private' }
KafkaSender >> partitionFor: keyBytes in: aKafkaTopic [

	| count |
	count := aKafkaTopic partitions size.
	^ keyBytes
		  ifNil: [ partitioner partitionWithoutKeyIn: aKafkaTopic name from: count ]
		  ifNotNil: [ partitioner partitionForKey: keyBytes in: count ]
]

{ #category : 'accessing' }
KafkaSender >> partitionStates [

	^ queues values flatCollect: [ :each | each values ] as: OrderedCollection
]

{ #category : 'private' }
KafkaSender >> queueFor: aKafkaRecord in: aKafkaTopic [

	| index |
	index := aKafkaRecord partition ifNil: [ self partitionFor: aKafkaRecord key in: aKafkaTopic ].
	^ (queues at: aKafkaTopic name ifAbsentPut: [ Dictionary new ])
		  at: index
		  ifAbsentPut: [ KafkaPartitionQueue topic: aKafkaTopic name partition: index ]
]

{ #category : 'private' }
KafkaSender >> removeBatches: aBlock [
	"The block answers those of one queue."

	^ self partitionStates flatCollect: [ :queue |
			  (aBlock value: queue) collect: [ :each |
					  self finish: each of: queue.
					  each ] ]
]

{ #category : 'sending' }
KafkaSender >> requestFor: pairs [

	| request topics |
	topics := OrderedDictionary new.
	pairs do: [ :each | (topics at: each key topic ifAbsentPut: [ OrderedCollection new ]) add: (self dataFor: each) ].
	request := KafkaProduceRequest new.
	^ request
		  transactionalId: identity transactionalId;
		  acks: producer acks;
		  timeoutMs: cluster settings requestTimeout asMilliSeconds;
		  topicData: (topics associations collect: [ :each |
						   KafkaProduceRequestTopicProduceData new
							   name: each key;
							   topicId: (cluster knownMetadata topics at: each key) id;
							   partitionData: each value;
							   yourself ]);
		  yourself
]

{ #category : 'answers' }
KafkaSender >> retry: aKafkaProducerBatch of: aKafkaPartitionQueue after: aKafkaError [
	"Answers whether the batch goes back to its queue."

	aKafkaProducerBatch lastError: aKafkaError.
	(self isOutOfOrder: aKafkaError of: aKafkaProducerBatch in: aKafkaPartitionQueue) ifTrue: [
			aKafkaPartitionQueue retry: aKafkaProducerBatch at: 0.
			^ true ].
	(aKafkaError isRetriable and: [ isAborting not ]) ifFalse: [ ^ false ].
	aKafkaPartitionQueue retry: aKafkaProducerBatch at: 0.
	self postpone: aKafkaPartitionQueue after: aKafkaError attempts: aKafkaProducerBatch attempts.
	^ true
]

{ #category : 'accessing' }
KafkaSender >> role [

	^ #produce
]

{ #category : 'sending' }
KafkaSender >> send: pairs over: aKafkaConnection [
	"In several requests when there is very much."

	| part size |
	part := OrderedCollection new.
	size := 0.
	pairs do: [ :each |
			(part isNotEmpty and: [ size + each value bytes size > self maximumRequestSize ]) ifTrue: [
					self sendRequestFor: part over: aKafkaConnection.
					part := OrderedCollection new.
					size := 0 ].
			part add: each.
			size := size + each value bytes size ].
	self sendRequestFor: part over: aKafkaConnection
]

{ #category : 'sending' }
KafkaSender >> sendRequestFor: pairs over: aKafkaConnection [

	| request promise |
	promise := [
		           | version |
		           version := aKafkaConnection versionFor: KafkaProduceRequest.
		           request := self requestFor: pairs.
		           producer acks = 0
			           ifTrue: [ aKafkaConnection sendWithoutAnswer: request version: version ]
			           ifFalse: [ aKafkaConnection send: request version: version within: cluster settings requestTimeout ] ]
		           on: KafkaError
		           do: [ :error | KafkaPromise failed: error ].
	promise whenDone: [ self take: promise of: request for: pairs ]
]

{ #category : 'initialization' }
KafkaSender >> setProducer: aKafkaProducer identity: aKafkaProducerIdentity [

	producer := aKafkaProducer.
	cluster := aKafkaProducer cluster.
	identity := aKafkaProducerIdentity
]

{ #category : 'flushing' }
KafkaSender >> signalLostError [

	| error |
	guard critical: [
			error := firstLostError.
			firstLostError := nil ].
	error ifNotNil: [ error copy signal ]
]

{ #category : 'private' }
KafkaSender >> sizeOf: aKafkaRecord [
	"A little more than it takes in a batch."

	| size |
	size := 30.
	aKafkaRecord key ifNotNil: [ :bytes | size := size + bytes size ].
	aKafkaRecord value ifNotNil: [ :bytes | size := size + bytes size ].
	aKafkaRecord headers do: [ :each |
		size := size + (4 * each key size) + 10 + (each value ifNil: [ 0 ] ifNotNil: [ :bytes | bytes size ]) ].
	^ size
]

{ #category : 'running' }
KafkaSender >> stopBecause: aKafkaError [
	"All that is not confirmed yet fails with this error."

	| lost |
	super stopBecause: aKafkaError.
	lost := guard critical: [ self removeBatches: [ :queue | queue unfinished ] ].
	lost do: [ :each | self lose: each because: aKafkaError ]
]

{ #category : 'answers' }
KafkaSender >> take: aKafkaPromise for: aKafkaProducerBatch of: aKafkaPartitionQueue [
	"Answers whether the batch is finished now. It was already when I had to stop."

	| error |
	(aKafkaPartitionQueue isOnItsWay: aKafkaProducerBatch) ifFalse: [ ^ false ].
	error := aKafkaPromise error.
	(error isNotNil and: [ self retry: aKafkaProducerBatch of: aKafkaPartitionQueue after: error ]) ifTrue: [ ^ false ].
	error ifNil: [ aKafkaPartitionQueue beRecognized ].
	self finish: aKafkaProducerBatch of: aKafkaPartitionQueue.
	^ true
]

{ #category : 'answers' }
KafkaSender >> take: aKafkaPromise of: aProduceRequest for: pairs [
	"In the process that reads the connection. The promises are kept outside of the guard."

	| finished |
	finished := OrderedCollection new.
	guard critical: [
			pairs do: [ :each |
					| answer |
					answer := aKafkaPromise isFailed
						          ifTrue: [ aKafkaPromise ]
						          ifFalse: [ self answerFor: each key to: aProduceRequest in: aKafkaPromise value ].
					(self take: answer for: each value of: each key) ifTrue: [ finished add: each value -> answer ] ] ].
	finished do: [ :each |
			each value isFailed
				ifTrue: [ self lose: each key because: each value error ]
				ifFalse: [ each key promise value: each value value ] ].
	wakeup signal
]

{ #category : 'private' }
KafkaSender >> takeReadyBatchesAt: now [
	"At most one batch for each partition. Answers a dictionary, from a connection to associations of a queue and its batch."

	| ready |
	ready := OrderedDictionary new.
	self partitionStates do: [ :queue |
			self needsIdentity ifTrue: [ ^ ready ].
			queue needsNewEpoch ifTrue: [ self beginAgain: queue ].
			(queue readyBatchAt: now linger: self linger limit: self limitInFlight) ifNotNil: [ :batch |
					(self connectionFor: queue) ifNotNil: [ :connection |
							(producer isIdempotent and: [ queue isNumbered not ]) ifTrue: [ self number: queue ].
							queue take: batch transactional: identity isTransactional.
							hasSent := true.
							(ready at: connection ifAbsentPut: [ OrderedCollection new ]) add: queue -> batch ] ] ].
	^ ready
]

{ #category : 'adding' }
KafkaSender >> waitForRoom [

	| end |
	bufferedSize < producer bufferSize ifTrue: [ ^ self ].
	end := Time millisecondClockValue + producer deliveryTimeout asMilliSeconds.
	[ bufferedSize < producer bufferSize or: [ failure isNotNil ] ] whileFalse: [
			Time millisecondClockValue > end ifTrue: [
					KafkaTimeout signal: ('{1} bytes of records wait for their confirmation, and there was no room for more for {2}' format: {
								 bufferedSize.
								 producer deliveryTimeout humanReadablePrintString }) ].
			room waitTimeoutMilliseconds: 100 ]
]

{ #category : 'running' }
KafkaSender >> work [
	"A batch that is full or old enough, and all of them while somebody flushes."

	| now ready |
	self loseOldBatches.
	(guard critical: [ self partitionStates anySatisfy: [ :each | each hasWork ] ]) ifFalse: [ ^ nil ].
	self lookAtConnections.
	[
		self needsIdentity ifTrue: [ self obtainIdentity ].
		now := Time millisecondClockValue.
		ready := guard critical: [ self takeReadyBatchesAt: now ].
		ready isEmpty ] whileFalse: [ ready keysAndValuesDo: [ :connection :pairs | self send: pairs over: connection ] ].
	^ guard critical: [
			  self
				  millisecondsUntil:
				  (self partitionStates collect: [ :each | each nextTimeWithLinger: self linger limit: self limitInFlight ])
				  from: now ]
]
