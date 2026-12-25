"
I check a producer against a broker in the image, which refuses a batch, or loses an answer, when a test wants it.
"
Class {
	#name : 'KafkaProducerTest',
	#superclass : 'KafkaFakeBrokerTestCase',
	#instVars : [
		'log',
		'producer'
	],
	#category : 'Kafka-Tests-Producer',
	#package : 'Kafka-Tests',
	#tag : 'Producer'
}

{ #category : 'helpers' }
KafkaProducerTest >> assertOnce: count [
	"In their order, none lost and none twice."

	self assert: (log valuesOf: 'fruits' at: self partition) equals: ((1 to: count) collect: [ :each | each printString ] as: Array)
]

{ #category : 'helpers' }
KafkaProducerTest >> newProducer [

	| new |
	new := KafkaProducer on: broker address.
	new deliveryTimeout: 10 seconds.
	new settings firstRetryDelay: 5 milliSeconds.
	^ new
]

{ #category : 'helpers' }
KafkaProducerTest >> partition [

	^ KafkaPartitioner new partitionForKey: 'k' utf8Encoded in: 3
]

{ #category : 'helpers' }
KafkaProducerTest >> send: count [
	"All to one partition, one batch for ten records."

	^ (1 to: count) collect: [ :each |
			  each \\ 10 = 0 ifTrue: [ 1 milliSecond wait ].
			  producer send: each printString to: 'fruits' key: 'k' ]
]

{ #category : 'running' }
KafkaProducerTest >> setUp [

	super setUp.
	log := KafkaFakeLog on: broker topics: #( 'fruits' ) partitions: 3.
	producer := self newProducer
]

{ #category : 'running' }
KafkaProducerTest >> tearDown [

	[ producer close ]
		on: KafkaError
		do: [ "The test has looked at it" ].
	super tearDown
]

{ #category : 'tests' }
KafkaProducerTest >> testAcksOfTheLeaderOnly [
	"No numbers, so no producer id."

	producer acks: 1.
	self send: 100.
	producer flush.
	self assertOnce: 100.
	self assert: (broker requestsOf: KafkaProduceRequest) first acks equals: 1.
	self assert: log numberOfProducers equals: 0
]

{ #category : 'tests' }
KafkaProducerTest >> testBatchesBySize [
	"A full batch does not wait for the time."

	| deliveries |
	producer
		linger: 1 hour;
		batchSize: 1000.
	deliveries := (1 to: 9) collect: [ :each | producer send: (String new: 400 withAll: $a) to: 'fruits' key: 'k' ].
	self assert: [ deliveries eighth isDone ] becomesTrueWithin: 5 seconds.
	self deny: deliveries ninth isDone
]

{ #category : 'tests' }
KafkaProducerTest >> testBatchesBySizeWithoutKey [
	"The record that has no more room goes to another partition. The batch that it leaves behind goes at once all the same."

	| deliveries |
	producer
		linger: 1 hour;
		batchSize: 1000.
	deliveries := (1 to: 30) collect: [ :each | producer send: (String new: 400 withAll: $a) to: 'fruits' ].
	self assert: [ (deliveries first: 28) allSatisfy: [ :each | each isDone ] ] becomesTrueWithin: 5 seconds.
	self deny: deliveries last isDone
]

{ #category : 'tests' }
KafkaProducerTest >> testBatchesByTime [

	producer linger: 100 milliSeconds.
	(self send: 20) last wait.
	self assert: (broker requestsOf: KafkaProduceRequest) size equals: 1
]

{ #category : 'tests' }
KafkaProducerTest >> testBrokerGoesAwayAndComesBack [

	| port |
	(producer send: '1' to: 'fruits' key: 'k') wait.
	port := broker port.
	broker stop.
	producer send: '2' to: 'fruits' key: 'k'.
	50 milliSeconds wait.
	broker startOn: port.
	producer send: '3' to: 'fruits' key: 'k'.
	producer flush.
	self assertOnce: 3
]

{ #category : 'tests' }
KafkaProducerTest >> testClose [

	| delivery |
	producer linger: 1 hour.
	delivery := producer send: 'pear' to: 'fruits' key: 'k'.
	producer close.
	self assert: delivery offset equals: 0.
	self assert: producer isClosed.
	self should: [ producer send: 'pear' to: 'fruits' ] raise: KafkaClosed.
	self assert: [ broker numberOfConnections = 0 ] becomesTrueWithin: 5 seconds
]

{ #category : 'tests' }
KafkaProducerTest >> testCodecThatFails [
	"Only the batch is lost, and nobody waits for ever."

	| isBroken lost |
	isBroken := true.
	producer instVarNamed: #codec put: (KafkaFailingCodec new
			 failWhen: [ isBroken ];
			 yourself).
	lost := producer send: 'pear' to: 'fruits' key: 'k'.
	{
		[ lost wait: 5 seconds ].
		[ producer flush ] } do: [ :each |
			self
				should: each
				raise: KafkaError
				whoseDescriptionIncludes: 'the library is not there'
				description: 'The error of the codec' ].
	isBroken := false.
	(producer send: 'apple' to: 'fruits' key: 'k') wait: 5 seconds.
	self assert: (log valuesOf: 'fruits' at: self partition) equals: #( 'apple' ).
	self assert: producer sender bufferedSize equals: 0
]

{ #category : 'tests' }
KafkaProducerTest >> testCompression [

	producer compression: #gzip.
	self send: 100.
	producer flush.
	self assertOnce: 100
]

{ #category : 'tests' }
KafkaProducerTest >> testEncoders [

	producer
		keyEncoder: [ :key | key printString ];
		valueEncoder: [ :value | ByteArray with: value ].
	(producer send: 7 to: 'fruits' key: 12) wait.
	self
		assert:
		((0 to: 2) flatCollect: [ :each | (log recordsOf: 'fruits' at: each) collect: [ :record | record keyString -> record value ] ])
		equals: { ('12' -> #[ 7 ]) }
]

{ #category : 'tests' }
KafkaProducerTest >> testFailureStopsTheProducer [
	"An error that nobody expects reaches all who wait, and the lock is free."

	| delivery |
	producer linger: 1 hour.
	delivery := producer send: 'pear' to: 'fruits' key: 'k'.
	producer linger: nil.
	self
		should: [ delivery wait: 5 seconds ]
		raise: KafkaError
		whoseDescriptionIncludes: 'The client has failed'
		description: 'Those who wait are told'.
	self should: [ producer send: 'apple' to: 'fruits' key: 'k' ] raise: KafkaError
]

{ #category : 'tests' }
KafkaProducerTest >> testFlush [

	| deliveries |
	producer linger: 1 hour.
	deliveries := self send: 100.
	producer flush.
	deliveries do: [ :each | self assert: each isDone ].
	self assert: (deliveries collect: [ :each | each offset ]) equals: (0 to: 99) asArray.
	self assertOnce: 100
]

{ #category : 'tests' }
KafkaProducerTest >> testFullBatchGoesAtOnce [
	"Also when no other one comes behind it."

	producer
		linger: 1 hour;
		batchSize: 1000.
	(producer send: (String new: 5000 withAll: $a) to: 'fruits' key: 'k') wait: 5 seconds
]

{ #category : 'tests' }
KafkaProducerTest >> testLargeRecord [
	"Larger than a batch: it gets one of its own."

	producer batchSize: 100.
	(producer send: (String new: 5000 withAll: $a) to: 'fruits' key: 'k') wait.
	self assert: (log valuesOf: 'fruits' at: self partition) first size equals: 5000
]

{ #category : 'tests' }
KafkaProducerTest >> testLostAnswers [
	"The broker has the batch, but the producer does not know it."

	| count |
	count := 0.
	log loseAnswer: [ (count := count + 1) \\ 3 = 0 ].
	self send: 500.
	producer flush.
	self assertOnce: 500
]

{ #category : 'tests' }
KafkaProducerTest >> testLostBatch [
	"MESSAGE_TOO_LARGE can not be tried again. The next ones are written all the same, after a new start of the numbers."

	| deliveries isRefused left |
	isRefused := false.
	producer
		linger: 0 milliSeconds;
		batchSize: 200.
	(producer send: 'first' to: 'fruits' key: 'k') wait.
	log refuse: [ :batch |
			(isRefused not and: [ batch records anySatisfy: [ :each | each valueString = '5' ] ]) ifTrue: [
					isRefused := true.
					10 ] ].
	deliveries := self send: 100.
	self
		should: [ producer flush ]
		raise: KafkaServerError
		whoseDescriptionIncludes: 'MESSAGE_TOO_LARGE'
		description: 'The first error'.
	producer flush.
	self assert: (deliveries at: 5) isFailed.
	self should: [ (deliveries at: 5) offset ] raise: KafkaServerError.
	left := (1 to: 100) reject: [ :each | (deliveries at: each) isFailed ].
	self assert: (log valuesOf: 'fruits' at: self partition) equals: #( 'first' ) , (left collect: [ :each | each printString ])
]

{ #category : 'tests' }
KafkaProducerTest >> testManyProcesses [

	| done |
	done := Semaphore new.
	1 to: 10 do: [ :process |
			[
				1 to: 100 do: [ :each |
						producer send: (process * 1000 + each) printString to: 'fruits' key: 'k'.
						Processor yield ].
				done signal ] fork ].
	10 timesRepeat: [ done wait ].
	producer flush.
	self assert: (log valuesOf: 'fruits' at: self partition) asSet size equals: 1000.
	self assert: (log valuesOf: 'fruits' at: self partition) size equals: 1000
]

{ #category : 'tests' }
KafkaProducerTest >> testNoAcks [

	| delivery |
	producer acks: 0.
	delivery := producer send: '1' to: 'fruits' key: 'k'.
	self assert: delivery offset isNil.
	self assert: [ (log valuesOf: 'fruits' at: self partition) size = 1 ] becomesTrueWithin: 5 seconds
]

{ #category : 'tests' }
KafkaProducerTest >> testNoRoomDoesNotWaitForTheLinger [
	"Nothing is on its way, so the records that wait have to go."

	| sent |
	producer
		linger: 1 hour;
		bufferSize: 1000;
		deliveryTimeout: 5 seconds.
	sent := (1 to: 3) collect: [ :each | producer send: (String new: 1000 withAll: $a) to: 'fruits' key: 'k' ].
	self assert: sent second isDone.
	self deny: sent third isDone
]

{ #category : 'tests' }
KafkaProducerTest >> testRefusedAndLost [
	"Both, by chance, with small batches and several of them on their way."

	| random |
	random := Random seed: 42.
	log refuse: [ (random nextInteger: 5) = 1 ifTrue: [ 7 ] ].
	log loseAnswer: [ (random nextInteger: 10) = 1 ].
	producer
		linger: 0 milliSeconds;
		batchSize: 200.
	self send: 1000.
	producer flush.
	self assertOnce: 1000
]

{ #category : 'tests' }
KafkaProducerTest >> testRefusedBatchIsSentAgain [
	"NOT_LEADER_OR_FOLLOWER, so the metadata is asked again."

	| count |
	count := 0.
	log refuse: [ (count := count + 1) < 4 ifTrue: [ 6 ] ].
	self send: 200.
	producer flush.
	self assertOnce: 200.
	self assert: (broker requestsOf: KafkaMetadataRequest) size > 1
]

{ #category : 'tests' }
KafkaProducerTest >> testRoomIsFreeAgain [
	"What the batches took is given back, no more and no less."

	producer
		linger: 0 milliSeconds;
		batchSize: 200.
	self send: 100.
	producer flush.
	self assert: producer sender bufferedSize equals: 0.
	producer linger: 1 hour.
	producer send: 'pear' to: 'fruits' key: 'k'.
	self assert: producer sender bufferedSize > 0
]

{ #category : 'tests' }
KafkaProducerTest >> testSend [

	| delivery record |
	delivery := producer send: 'pear' to: 'fruits' key: 'k'.
	self assert: delivery offset equals: 0.
	self assert: delivery partition equals: self partition.
	self assert: delivery isDone.
	self deny: delivery isFailed.
	record := (log recordsOf: 'fruits' at: self partition) first.
	self assert: record keyString equals: 'k'.
	self assert: record valueString equals: 'pear'.
	self assert: record timestamp - KafkaRecord now < 5000
]

{ #category : 'tests' }
KafkaProducerTest >> testSendRecord [

	| record |
	record := KafkaRecord to: 'fruits' value: 'pear'.
	record
		partition: 2;
		timestamp: 12345;
		headerAt: 'color' put: 'green';
		headerAt: 'raw' put: #[ 1 2 ].
	(producer sendRecord: record) wait.
	record := (log recordsOf: 'fruits' at: 2) first.
	self assert: record timestamp equals: 12345.
	self assert: record key isNil.
	self assert: (record headerStringAt: 'color') equals: 'green'.
	self assert: (record headerAt: 'raw' ifAbsent: [ nil ]) equals: #[ 1 2 ]
]

{ #category : 'tests' }
KafkaProducerTest >> testSendWithoutValue [
	"With a key, it tells a compacted topic to forget the key."

	(producer send: nil to: 'fruits' key: 'k') wait.
	self assert: (log recordsOf: 'fruits' at: self partition) first value isNil
]

{ #category : 'tests' }
KafkaProducerTest >> testTimeout [

	producer deliveryTimeout: 200 milliSeconds.
	log refuse: [ 7 ].
	producer send: 'pear' to: 'fruits' key: 'k'.
	self
		should: [ producer flush ]
		raise: KafkaTimeout
		whoseDescriptionIncludes: 'REQUEST_TIMED_OUT'
		description: 'The last error is told'
]

{ #category : 'tests' }
KafkaProducerTest >> testUnknownPartition [

	self
		should: [
				producer sendRecord: ((KafkaRecord to: 'fruits' value: 'pear')
						 partition: 3;
						 yourself) ]
		raise: KafkaServerError
]

{ #category : 'tests' }
KafkaProducerTest >> testWaitsForRoom [

	| process isSent isHeld |
	isSent := false.
	isHeld := true.
	log refuse: [ isHeld ifTrue: [ 7 ] ].
	producer bufferSize: 1000.
	producer send: (String new: 1000) to: 'fruits' key: 'k'.
	process := [
		           producer send: 'pear' to: 'fruits' key: 'k'.
		           isSent := true ] fork.
	100 milliSeconds wait.
	self deny: isSent.
	isHeld := false.
	self assert: [ isSent ] becomesTrueWithin: 5 seconds.
	process terminate
]

{ #category : 'tests' }
KafkaProducerTest >> testWhenDone [

	| seen |
	(producer send: 'pear' to: 'fruits' key: 'k') whenDone: [ :delivery | seen := delivery offset ].
	self assert: [ seen = 0 ] becomesTrueWithin: 5 seconds
]

{ #category : 'tests' }
KafkaProducerTest >> testWrongAcks [

	self should: [ producer acks: 2 ] raise: KafkaNotSupported
]

{ #category : 'tests' }
KafkaProducerTest >> testWrongHeader [
	"Its key is no string. The record is refused, and no empty batch is left behind."

	self
		should: [
				producer sendRecord: ((KafkaRecord to: 'fruits' value: 'pear')
						 partition: 0;
						 headers: { (#[ 1 ] -> 'red') };
						 yourself) ]
		raise: MessageNotUnderstood.
	producer flush.
	self assertEmpty: (broker requestsOf: KafkaProduceRequest)
]

{ #category : 'tests' }
KafkaProducerTest >> testWrongTimestamp [
	"It is refused at once, and leaves nothing behind."

	{
		(2 raisedTo: 70).
		-1.
		1.5.
		'now' } do: [ :each |
			self
				should: [
						producer sendRecord: ((KafkaRecord to: 'fruits' value: 'pear')
								 timestamp: each;
								 yourself) ]
				raise: KafkaUnwritableValue ].
	producer sendRecord: ((KafkaRecord to: 'fruits' value: 'apple')
			 partition: 0;
			 timestamp: (2 raisedTo: 63) - 1;
			 yourself).
	producer flush.
	self assert: (log valuesOf: 'fruits' at: 0) equals: #( 'apple' )
]
