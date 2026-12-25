"
I send the batches of a KafkaProducer, in a process of my own.

Each time that I wake up, I look at the KafkaPartitionQueue of each partition, take the batches that may go, and send one request to each broker that leads some of these partitions.

When an answer comes, the process that reads the connection tells me. I decide what to do with each batch: it is done, it goes back to its queue, or it is lost for good.

- queues: from the name of a topic to a dictionary, from the number of a partition to its KafkaPartitionQueue;
- room: signaled when a batch is finished, for those who wait because bufferedSize is too large;
- waiters: how many of them there are;
- flushes: how many calls of #flush wait now. While somebody waits for room or for a flush, no batch waits for more records;
- identity: who I am for the brokers;
- firstLostError: of the first batch that was lost since the last #flush;
- transactionError: the first error in the transaction of now. Unlike firstLostError it stays until the next transaction, also when the user has seen it. This transaction can only be given up;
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
		'hasSent',
		'waiters',
		'transactionError'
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

	| size |
	size := self sizeOf: aKafkaRecord.
	self waitForRoom.
	^ guard critical: [
			  failure ifNotNil: [ failure copy signal ].
			  self put: aKafkaRecord in: aKafkaTopic size: size ]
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
	transactionError := nil.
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
	self inTransactionDo: [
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

{ #category : 'transactions' }
KafkaSender >> inTransactionDo: aBlock [
	"One step of the transaction. When it fails, the transaction can only be given up, also when the user catches the error."

	^ aBlock
		  on: Error
		  do: [ :error |
				  transactionError ifNil: [ transactionError := error ].
				  error pass ]
]

{ #category : 'initialization' }
KafkaSender >> initialize [

	super initialize.
	partitioner := KafkaPartitioner new.
	queues := Dictionary new.
	room := Semaphore new.
	waiters := 0.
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
	"No batch waits for more records while somebody needs its room or its end."

	^ flushes + waiters > 0
		  ifTrue: [ 0 ]
		  ifFalse: [ producer linger asMilliSeconds ]
]

{ #category : 'private' }
KafkaSender >> lose: aKafkaProducerBatch because: aKafkaError [

	guard critical: [
			firstLostError ifNil: [ firstLostError := aKafkaError ].
			transactionError ifNil: [ transactionError := aKafkaError ] ].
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
KafkaSender >> newBatchFor: aKafkaPartitionQueue [

	^ KafkaProducerBatch
		  topic: aKafkaPartitionQueue topic
		  partition: aKafkaPartitionQueue partition
		  codec: producer codec
		  limit: producer batchSize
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
	"nil when there is none with enough room. Then a record without a key may go to another partition, and the full batch that it leaves behind can be sent."

	| queue batch |
	queue := self queueFor: aKafkaRecord in: aKafkaTopic.
	(batch := queue openBatchFor: size) ifNotNil: [ ^ batch ].
	(aKafkaRecord key isNil and: [ aKafkaRecord partition isNil and: [ queue hasWork ] ]) ifFalse: [ ^ nil ].
	wakeup signal.
	partitioner forgetChoiceIn: aKafkaTopic name.
	^ (self queueFor: aKafkaRecord in: aKafkaTopic) openBatchFor: size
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

{ #category : 'adding' }
KafkaSender >> put: aKafkaRecord in: aKafkaTopic size: size [
	"A new batch goes to its queue with its first record, so a record that can not be written leaves nothing behind."

	| newQueue batch before delivery |
	batch := self openBatchFor: aKafkaRecord in: aKafkaTopic size: size.
	before := batch ifNil: [ 0 ] ifNotNil: [ batch size ].
	batch ifNil: [
			newQueue := self queueFor: aKafkaRecord in: aKafkaTopic.
			batch := self newBatchFor: newQueue ].
	delivery := batch
		            key: aKafkaRecord key
		            value: aKafkaRecord value
		            headers: aKafkaRecord headers
		            timestamp: aKafkaRecord timestamp.
	bufferedSize := bufferedSize - before + batch size.
	newQueue ifNotNil: [ newQueue add: batch ].
	(newQueue isNotNil or: [ batch isFull ]) ifTrue: [ wakeup signal ].
	^ delivery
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
KafkaSender >> sendReadyBatches [
	"Until nothing more can go. Answers the time of the last look."

	| now ready lost |
	[
		self needsIdentity ifTrue: [ self obtainIdentity ].
		now := Time millisecondClockValue.
		lost := OrderedCollection new.
		ready := guard critical: [ self takeReadyBatchesAt: now losing: lost ].
		ready isEmpty and: [ lost isEmpty ] ] whileFalse: [
			lost do: [ :each | self lose: each because: each lastError ].
			ready keysAndValuesDo: [ :connection :pairs | self send: pairs over: connection ] ].
	^ now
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

{ #category : 'transactions' }
KafkaSender >> signalTransactionError [
	"Something of the transaction is lost, so the rest must not be seen alone."

	transactionError ifNotNil: [ transactionError copy signal ]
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

{ #category : 'sending' }
KafkaSender >> take: aKafkaProducerBatch of: aKafkaPartitionQueue [
	"Answers whether it can be sent. When its records can not be packed, only this batch is lost."

	(KafkaError errorIn: [ aKafkaProducerBatch prepare ] saying: 'The records can not be packed') ifNotNil: [ :error |
			aKafkaProducerBatch lastError: error.
			self finish: aKafkaProducerBatch of: aKafkaPartitionQueue.
			^ false ].
	(producer isIdempotent and: [ aKafkaPartitionQueue isNumbered not ]) ifTrue: [ self number: aKafkaPartitionQueue ].
	aKafkaPartitionQueue take: aKafkaProducerBatch transactional: identity isTransactional.
	hasSent := true.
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
KafkaSender >> takeReadyBatchesAt: now losing: lost [
	"At most one batch for each partition. Answers a dictionary, from a connection to associations of a queue and its batch. Those that can not be sent are added to the lost ones."

	| ready |
	ready := OrderedDictionary new.
	self partitionStates do: [ :queue |
			self needsIdentity ifTrue: [ ^ ready ].
			queue needsNewEpoch ifTrue: [ self beginAgain: queue ].
			(queue readyBatchAt: now linger: self linger limit: self limitInFlight) ifNotNil: [ :batch |
					(self connectionFor: queue) ifNotNil: [ :connection |
							(self take: batch of: queue)
								ifTrue: [ (ready at: connection ifAbsentPut: [ OrderedCollection new ]) add: queue -> batch ]
								ifFalse: [ lost add: batch ] ] ] ].
	^ ready
]

{ #category : 'adding' }
KafkaSender >> waitForRoom [

	bufferedSize < producer bufferSize ifTrue: [ ^ self ].
	guard critical: [ waiters := waiters + 1 ].
	[
		wakeup signal.
		self waitForRoomWithin: producer deliveryTimeout ] ensure: [ guard critical: [ waiters := waiters - 1 ] ]
]

{ #category : 'adding' }
KafkaSender >> waitForRoomWithin: aDuration [

	| end |
	end := Time millisecondClockValue + aDuration asMilliSeconds.
	[ bufferedSize < producer bufferSize or: [ failure isNotNil ] ] whileFalse: [
			Time millisecondClockValue > end ifTrue: [
					KafkaTimeout signal: ('{1} bytes of records wait for their confirmation, and there was no room for more for {2}' format: {
								 bufferedSize.
								 aDuration humanReadablePrintString }) ].
			room waitTimeoutMilliseconds: 100 ]
]

{ #category : 'running' }
KafkaSender >> work [
	"A batch that is full or old enough, and all of them while somebody waits for a flush or for room."

	| now |
	self loseOldBatches.
	(guard critical: [ self partitionStates anySatisfy: [ :each | each hasWork ] ]) ifFalse: [ ^ nil ].
	self lookAtConnections.
	now := self sendReadyBatches.
	^ guard critical: [
			  self
				  millisecondsUntil:
				  (self partitionStates collect: [ :each | each nextTimeWithLinger: self linger limit: self limitInFlight ])
				  from: now ]
]
