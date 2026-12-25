"
I test a consumer without a group, against KafkaFakeTopics.
"
Class {
	#name : 'KafkaConsumerTest',
	#superclass : 'KafkaFakeBrokerTestCase',
	#instVars : [
		'topics',
		'consumer'
	],
	#category : 'Kafka-Tests-Consumer',
	#package : 'Kafka-Tests',
	#tag : 'Consumer'
}

{ #category : 'helping' }
KafkaConsumerTest >> newConsumer [

	| new |
	new := KafkaConsumer on: broker address topics: #( 'fruits' ).
	new maximumWait: 20 milliSeconds.
	new settings
		firstRetryDelay: 5 milliSeconds;
		retryTimeout: 2 seconds.
	^ new
]

{ #category : 'running' }
KafkaConsumerTest >> setUp [

	super setUp.
	topics := KafkaFakeTopics on: broker topics: #( 'fruits' ) partitions: 2.
	consumer := self newConsumer
]

{ #category : 'running' }
KafkaConsumerTest >> tearDown [

	consumer close.
	super tearDown
]

{ #category : 'tests - failures' }
KafkaConsumerTest >> testBrokerDropsTheConnection [

	topics add: #( 'pear' ) to: 'fruits' at: 0.
	self assert: consumer next valueString equals: 'pear'.
	broker dropConnections.
	topics add: #( 'apple' ) to: 'fruits' at: 0.
	self assert: consumer next valueString equals: 'apple'
]

{ #category : 'tests' }
KafkaConsumerTest >> testCanNotCommit [

	self should: [ consumer commit ] raise: KafkaNotSupported
]

{ #category : 'tests - blocks' }
KafkaConsumerTest >> testCloseFromAnotherProcess [

	| isDone |
	isDone := false.
	[
		consumer do: [ :each |  ].
		isDone := true ] forkAt: Processor userInterruptPriority.
	50 milliSeconds wait.
	consumer close.
	self assert: [ isDone ] becomesTrueWithin: 2 seconds.
	self should: [ consumer next ] raise: KafkaClosed
]

{ #category : 'tests - failures' }
KafkaConsumerTest >> testDamagedBatch [
	"Nothing is left out in silence. The records before it are read, and the user decides."

	| bytes |
	topics add: #( 'pear' ) to: 'fruits' at: 0.
	bytes := (KafkaRecordBatchWriter new
		          key: nil
		          value: #[ 1 2 3 ]
		          headers: #(  )
		          timestamp: 0;
		          finish;
		          yourself) bytes.
	bytes at: bytes size put: 77.
	topics
		addBytes: bytes to: 'fruits' at: 0;
		add: #( 'apple' ) to: 'fruits' at: 0.
	self assert: consumer next valueString equals: 'pear'.
	2 timesRepeat: [ self should: [ consumer next ] raise: KafkaDamagedData ].
	consumer seek: 2 partition: 0 of: 'fruits'.
	self assert: consumer next valueString equals: 'apple'
]

{ #category : 'tests - blocks' }
KafkaConsumerTest >> testDecoders [

	topics add: #( '12' '30' ) to: 'fruits' at: 0.
	consumer valueDecoder: [ :bytes | bytes utf8Decoded asInteger ].
	self assert: (consumer upToEnd collect: [ :each | each value ]) equals: #( 12 30 )
]

{ #category : 'tests' }
KafkaConsumerTest >> testDelay [

	topics add: #( 'pear' 'apple' 'plum' ) to: 'fruits' at: 0.
	consumer next.
	self assert: consumer partitions first lag equals: 2
]

{ #category : 'tests - places' }
KafkaConsumerTest >> testDeletedRecords [
	"The broker has deleted what the consumer would read next. The policy says where it goes on."

	topics
		add: #( 'pear' ) to: 'fruits' at: 0;
		add: #( 'apple' ) to: 'fruits' at: 0;
		add: #( 'plum' ) to: 'fruits' at: 0.
	consumer partitions.
	topics deleteBefore: 2 in: 'fruits' at: 0.
	consumer seek: 0 partition: 0 of: 'fruits'.
	self assert: (self valuesOf: consumer upToEnd) equals: #( 'plum' )
]

{ #category : 'tests - blocks' }
KafkaConsumerTest >> testErrorInTheBlock [
	"The record was not read to its end, so it comes again."

	| seen |
	topics add: #( 'pear' 'apple' 'plum' ) to: 'fruits' at: 0.
	seen := OrderedCollection new.
	self
		should: [
				consumer do: [ :each |
						seen add: each valueString.
						seen size = 2 ifTrue: [ 1 / 0 ] ] ]
		raise: ZeroDivide.
	consumer do: [ :each |
			seen add: each valueString.
			seen size = 4 ifTrue: [ consumer stop ] ].
	self assert: seen asArray equals: #( 'pear' 'apple' 'apple' 'plum' )
]

{ #category : 'tests - failures' }
KafkaConsumerTest >> testErrorWhileCollecting [
	"No record gets lost between the consumer and the user."

	| isBad |
	isBad := true.
	topics add: #( 'pear' 'apple' 'plum' ) to: 'fruits' at: 0.
	consumer valueDecoder: [ :bytes |
			(isBad and: [ bytes = 'plum' utf8Encoded ]) ifTrue: [ self error: 'This can not be decoded' ].
			bytes utf8Decoded ].
	self
		should: [ consumer upToEnd ]
		raise: Error
		whoseDescriptionIncludes: 'decoded'
		description: 'It is told'.
	self assert: ((consumer poll: 1 second) collect: [ :each | each value ]) equals: #( 'pear' 'apple' ).
	self
		should: [ consumer poll: 1 second ]
		raise: Error
		whoseDescriptionIncludes: 'decoded'
		description: 'It is told'.
	isBad := false.
	self assert: ((consumer poll: 1 second) collect: [ :each | each value ]) equals: #( 'plum' )
]

{ #category : 'tests - failures' }
KafkaConsumerTest >> testForbiddenTopic [
	"An error that does not go away is told. The consumer can be used again."

	| isForbidden |
	isForbidden := true.
	topics add: #( 'pear' ) to: 'fruits' at: 0.
	topics refuse: [ isForbidden ifTrue: [ 29 ] ].
	self
		should: [ consumer next ]
		raise: KafkaServerError
		whoseDescriptionIncludes: 'TOPIC_AUTHORIZATION_FAILED'
		description: 'It says why'.
	isForbidden := false.
	self
		assert: ([ consumer next ]
				 on: KafkaServerError
				 do: [ :error | error retry ]) valueString
		equals: 'pear'
]

{ #category : 'tests - failures' }
KafkaConsumerTest >> testLastBatchIsCut [
	"A broker cuts its answer at a size."

	consumer onlyPartitions: #( 0 ).
	topics limit: 100.
	1 to: 20 do: [ :each | topics add: { each printString } to: 'fruits' at: 0 ].
	self assert: (self valuesOf: consumer upToEnd) equals: ((1 to: 20) collect: [ :each | each printString ] as: Array)
]

{ #category : 'tests - failures' }
KafkaConsumerTest >> testLeaderHasMoved [
	"NOT_LEADER_OR_FOLLOWER: the consumer asks again who leads."

	| count before |
	count := 0.
	topics add: #( 'pear' ) to: 'fruits' at: 0.
	consumer partitions.
	before := (broker requestsOf: KafkaMetadataRequest) size.
	topics refuse: [ (count := count + 1) < 4 ifTrue: [ 6 ] ].
	self assert: consumer next valueString equals: 'pear'.
	self assert: (broker requestsOf: KafkaMetadataRequest) size > before
]

{ #category : 'tests - failures' }
KafkaConsumerTest >> testLengthThatIsTooLong [
	"2 GB, or only a few bytes more than there are. The consumer reads two partitions, and hears of it all the same."

	#( 16r7FFFFFFF 200 ) withIndexDo: [ :length :index |
			| bytes name |
			name := 'fruits'.
			topics add: #( 'pear' ) to: name at: index - 1.
			bytes := (KafkaRecordBatchWriter new
				          key: nil
				          value: #[ 1 2 3 ]
				          headers: #(  )
				          timestamp: 0;
				          finish;
				          yourself) bytes.
			bytes
				replaceFrom: 9
				to: 12
				with: (KafkaWriter new
						 int32: length;
						 contents)
				startingAt: 1.
			topics addBytes: bytes to: name at: index - 1.
			self assert: (consumer nextWithin: 5 seconds) valueString equals: 'pear'.
			self should: [ consumer nextWithin: 5 seconds ] raise: KafkaDamagedData.
			consumer seek: 2 partition: index - 1 of: name ]
]

{ #category : 'tests' }
KafkaConsumerTest >> testNothingInThisTime [

	self assert: (consumer nextWithin: 50 milliSeconds) isNil.
	self assertEmpty: (consumer poll: 0 seconds)
]

{ #category : 'tests' }
KafkaConsumerTest >> testOnlySomePartitions [

	topics
		add: #( 'pear' ) to: 'fruits' at: 0;
		add: #( 'plum' ) to: 'fruits' at: 1.
	consumer onlyPartitions: #( 1 ).
	self assert: (self valuesOf: consumer upToEnd) equals: #( 'plum' ).
	self assert: (consumer partitions collect: [ :each | each key ]) equals: { ('fruits' -> 1) }
]

{ #category : 'tests - blocks' }
KafkaConsumerTest >> testPollIsBounded [

	topics add: ((1 to: 1200) collect: [ :each | each printString ]) to: 'fruits' at: 0.
	self assert: (consumer poll: 1 second) size equals: 500.
	self assert: (consumer poll: 1 second) size equals: 500.
	self assert: (consumer poll: 1 second) size equals: 200
]

{ #category : 'tests - transactions' }
KafkaConsumerTest >> testReadsAll [
	"Without #readsCommitted: the records of all transactions, but never their ends."

	topics
		add: #( 'pear' )
		to: 'fruits'
		at: 0
		producer: 7;
		end: 7
		commit: false
		to: 'fruits'
		at: 0;
		add: #( 'apple' )
		to: 'fruits'
		at: 0
		producer: 7.
	self assert: (self valuesOf: consumer upToEnd) equals: #( 'pear' 'apple' )
]

{ #category : 'tests - transactions' }
KafkaConsumerTest >> testReadsCommitted [

	topics
		add: #( 'pear' )
		to: 'fruits'
		at: 0
		producer: 7;
		add: #( 'stone' )
		to: 'fruits'
		at: 0
		producer: 8;
		add: #( 'apple' )
		to: 'fruits'
		at: 0
		producer: 7;
		end: 8
		commit: false
		to: 'fruits'
		at: 0;
		add: #( 'plum' )
		to: 'fruits'
		at: 0
		producer: 8;
		end: 7
		commit: true
		to: 'fruits'
		at: 0;
		end: 8
		commit: true
		to: 'fruits'
		at: 0;
		add: #( 'open' )
		to: 'fruits'
		at: 0
		producer: 7;
		add: #( 'fig' ) to: 'fruits' at: 0.
	consumer readsCommitted: true.
	self assert: (self valuesOf: consumer upToEnd) equals: #( 'pear' 'apple' 'plum' ).
	topics
		end: 7
		commit: true
		to: 'fruits'
		at: 0.
	self assert: (self valuesOf: consumer upToEnd) equals: #( 'open' 'fig' ).
	self assert: consumer partitions first position equals: 10
]

{ #category : 'tests' }
KafkaConsumerTest >> testReadsUpToTheEnd [

	topics
		add: #( 'pear' 'apple' ) to: 'fruits' at: 0;
		add: #( 'plum' ) to: 'fruits' at: 1;
		add: #( 'fig' ) to: 'fruits' at: 0.
	self assert: ((self valuesOf: consumer upToEnd) sorted: [ :a :b | a <= b ]) equals: #( 'apple' 'fig' 'pear' 'plum' ).
	self assertEmpty: consumer upToEnd.
	topics add: #( 'kiwi' ) to: 'fruits' at: 1.
	self assert: (self valuesOf: consumer upToEnd) equals: #( 'kiwi' )
]

{ #category : 'tests' }
KafkaConsumerTest >> testRecordKnowsItsPlace [

	| record |
	topics add: #( 'pear' 'apple' ) to: 'fruits' at: 1.
	consumer next.
	record := consumer next.
	self assert: record topic equals: 'fruits'.
	self assert: record partition equals: 1.
	self assert: record offset equals: 1.
	self assert: record timestamp equals: 1
]

{ #category : 'tests - places' }
KafkaConsumerTest >> testSeek [

	topics add: #( 'pear' 'apple' 'plum' ) to: 'fruits' at: 0.
	self assert: consumer upToEnd size equals: 3.
	consumer seek: 1 partition: 0 of: 'fruits'.
	self assert: (self valuesOf: consumer upToEnd) equals: #( 'apple' 'plum' ).
	consumer seekToBeginning.
	self assert: consumer next valueString equals: 'pear'.
	consumer seekToEnd.
	self assertEmpty: consumer upToEnd.
	consumer seekToTime: DateAndTime unixEpoch + 2 milliSeconds.
	self assert: (self valuesOf: consumer upToEnd) equals: #( 'plum' ).
	consumer seekToTime: DateAndTime unixEpoch + 3 milliSeconds.
	self assertEmpty: consumer upToEnd.
	self should: [ consumer seek: 1 partition: 7 of: 'fruits' ] raise: KafkaNoPlace
]

{ #category : 'tests - places' }
KafkaConsumerTest >> testStartsAtTheLatest [

	topics add: #( 'pear' ) to: 'fruits' at: 0.
	consumer startsAt: #latest.
	self assertEmpty: consumer upToEnd.
	topics add: #( 'apple' ) to: 'fruits' at: 0.
	self assert: (self valuesOf: consumer upToEnd) equals: #( 'apple' )
]

{ #category : 'tests - places' }
KafkaConsumerTest >> testStartsNowhere [

	consumer startsAt: #error.
	self should: [ consumer next ] raise: KafkaNoPlace.
	self should: [ consumer startsAt: #middle ] raise: KafkaNotSupported
]

{ #category : 'tests - blocks' }
KafkaConsumerTest >> testStopFromAnotherProcess [

	| isDone |
	isDone := false.
	[
		consumer do: [ :each |  ].
		isDone := true ] forkAt: Processor userInterruptPriority.
	50 milliSeconds wait.
	self deny: isDone.
	consumer stop.
	self assert: [ isDone ] becomesTrueWithin: 2 seconds.
	topics add: #( 'pear' ) to: 'fruits' at: 0.
	self assert: consumer next valueString equals: 'pear'
]

{ #category : 'tests' }
KafkaConsumerTest >> testTopicThatIsNotThere [

	| other |
	other := KafkaConsumer on: broker address topics: #( 'stones' ).
	other settings retryTimeout: 50 milliSeconds.
	[
		self
			should: [ other next ]
			raise: KafkaServerError
			whoseDescriptionIncludes: 'UNKNOWN_TOPIC'
			description: 'The error names it' ] ensure: [ other close ]
]

{ #category : 'tests' }
KafkaConsumerTest >> testWaitsForARecord [

	| found |
	[ found := consumer next ] forkAt: Processor userInterruptPriority.
	100 milliSeconds wait.
	self assert: found isNil.
	topics add: #( 'pear' ) to: 'fruits' at: 0.
	self assert: [ found isNotNil ] becomesTrueWithin: 3 seconds.
	self assert: found valueString equals: 'pear'
]

{ #category : 'helping' }
KafkaConsumerTest >> valuesOf: someRecords [

	^ someRecords collect: [ :each | each valueString ] as: Array
]
