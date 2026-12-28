"
I test what a consumer does when a broker that was behind becomes the leader: records are gone that it has read, and others get their offsets.
"
Class {
	#name : 'KafkaTruncationTest',
	#superclass : 'KafkaFakeBrokerTestCase',
	#instVars : [
		'topics',
		'consumer'
	],
	#category : 'Kafka-Tests-Consumer',
	#package : 'Kafka-Tests',
	#tag : 'Consumer'
}

{ #category : 'tests - groups' }
KafkaTruncationTest >> checkBrokerThatIsBehind: aSymbol [
	"The group has read after an election that the broker does not know yet. The next consumer waits for it, and goes on at the place of the group."

	| group |
	group := KafkaFakeGroup on: broker topics: #( 'fruits' ).
	group assign: { ('fruits' -> 0) }.
	topics
		elect: 'fruits' at: 0;
		add: #( 'pear' 'apple' ) to: 'fruits' at: 0.
	consumer close.
	consumer := self newReader.
	self assert: (self read: 2) equals: #( 'pear' 'apple' ).
	consumer close.
	topics
		add: #( 'plum' ) to: 'fruits' at: 0;
		fallBehind: 'fruits' at: 0.
	consumer := self newReader.
	consumer startsAt: aSymbol.
	self assert: (consumer nextWithin: 200 milliSeconds) isNil.
	topics elect: 'fruits' at: 0.
	self assert: (self read: 1) equals: #( 'plum' )
]

{ #category : 'helping' }
KafkaTruncationTest >> newReader [

	^ self prepare: (KafkaConsumer on: broker address group: 'readers' topics: #( 'fruits' ))
]

{ #category : 'helping' }
KafkaTruncationTest >> prepare: aConsumer [

	aConsumer maximumWait: 20 milliSeconds.
	aConsumer settings
		firstRetryDelay: 5 milliSeconds;
		retryTimeout: 2 seconds.
	^ aConsumer
]

{ #category : 'helping' }
KafkaTruncationTest >> read: count [

	^ (1 to: count) collect: [ :each | (consumer nextWithin: 3 seconds) valueString ] as: Array
]

{ #category : 'helping' }
KafkaTruncationTest >> readAndCut [
	"Three records are read, and two of them are lost."

	topics
		add: #( 'pear' ) to: 'fruits' at: 0;
		add: #( 'apple' 'plum' ) to: 'fruits' at: 0.
	self assert: (self read: 3) equals: #( 'pear' 'apple' 'plum' ).
	topics
		cut: 'fruits' at: 0 to: 1;
		add: #( 'fig' 'kiwi' 'lime' 'date' ) to: 'fruits' at: 0
]

{ #category : 'running' }
KafkaTruncationTest >> setUp [

	super setUp.
	topics := KafkaFakeTopics on: broker topics: #( 'fruits' ) partitions: 2.
	consumer := self prepare: (KafkaConsumer on: broker address topics: #( 'fruits' ))
]

{ #category : 'running' }
KafkaTruncationTest >> tearDown [

	consumer close.
	super tearDown
]

{ #category : 'tests' }
KafkaTruncationTest >> testAnotherLeaderHasAll [
	"Nothing is lost, and nothing comes twice."

	topics add: #( 'pear' 'apple' 'plum' ) to: 'fruits' at: 0.
	self assert: (self read: 2) equals: #( 'pear' 'apple' ).
	topics
		elect: 'fruits' at: 0;
		add: #( 'fig' ) to: 'fruits' at: 0.
	self assert: (self read: 2) equals: #( 'plum' 'fig' ).
	self assert: (consumer nextWithin: 50 milliSeconds) isNil
]

{ #category : 'tests - groups' }
KafkaTruncationTest >> testBrokerIsBehindAtEarliest [

	self checkBrokerThatIsBehind: #earliest
]

{ #category : 'tests - groups' }
KafkaTruncationTest >> testBrokerIsBehindAtLatest [

	self checkBrokerThatIsBehind: #latest
]

{ #category : 'tests - groups' }
KafkaTruncationTest >> testBrokerIsBehindWithError [

	self checkBrokerThatIsBehind: #error
]

{ #category : 'tests' }
KafkaTruncationTest >> testCutWhileItCollects [
	"The end that #upToEnd looked up is not one any more. It takes the new one, and does not wait for a record that never comes."

	| values |
	topics
		add: #( 'pear' ) to: 'fruits' at: 0;
		add: #( 'apple' 'plum' ) to: 'fruits' at: 0.
	consumer maximumPartitionBytes: 1.
	topics limit: 1.
	values := OrderedCollection new.
	consumer valueDecoder: [ :bytes |
			values isEmpty ifTrue: [
					topics cut: 'fruits' at: 0 to: 1.
					broker dropConnections ].
			values add: bytes utf8Decoded ].
	consumer upToEnd.
	self assert: values first equals: 'pear'.
	self assert: consumer partitions first position equals: values size
]

{ #category : 'tests - groups' }
KafkaTruncationTest >> testCutWhileNobodyReads [
	"The group keeps the epoch of the leader with its place, so the next consumer notices it too."

	| group |
	group := KafkaFakeGroup on: broker topics: #( 'fruits' ).
	group assign: { ('fruits' -> 0) }.
	consumer close.
	consumer := self newReader.
	self readAndCut.
	consumer close.
	self assert: (group offsetAt: 'fruits' -> 0) equals: 3.
	consumer := self newReader.
	self assert: (self read: 4) equals: #( 'fig' 'kiwi' 'lime' 'date' )
]

{ #category : 'tests' }
KafkaTruncationTest >> testError [
	"The user decides. Until then the error comes again."

	consumer startsAt: #error.
	consumer seekToBeginning.
	self readAndCut.
	2 timesRepeat: [
			self should: [ consumer nextWithin: 3 seconds ] raise: KafkaTruncatedLog withExceptionDo: [ :error |
					self assert: error offsets associations equals: { ('fruits' -> 0 -> 1) }.
					self assert: error messageText equals: 'The log of fruits-0 was cut at 1, and the consumer is at 3' ] ].
	consumer seek: 1 partition: 0 of: 'fruits'.
	self assert: (self read: 4) equals: #( 'fig' 'kiwi' 'lime' 'date' )
]

{ #category : 'tests' }
KafkaTruncationTest >> testGoesOnWhereTheLogWasCut [
	"Without the check the consumer would go on with 'date', and never see the three before it."

	self readAndCut.
	self assert: (self read: 4) equals: #( 'fig' 'kiwi' 'lime' 'date' )
]

{ #category : 'tests' }
KafkaTruncationTest >> testLatestGoesOnThereToo [
	"As the Java client, which only takes its policy when nobody knows where the log was cut."

	consumer startsAt: #latest.
	consumer partitions.
	self readAndCut.
	self assert: (self read: 4) equals: #( 'fig' 'kiwi' 'lime' 'date' )
]

{ #category : 'tests' }
KafkaTruncationTest >> testNobodyKnowsWhereItWasCut [
	"The new leader knows nothing about the one of before, so the consumer begins as without a place."

	broker
		on: KafkaOffsetForLeaderEpochRequest
		do: [ :request |
				| response |
				response := topics endsOf: request.
				request topics with: response topics do: [ :asked :answered |
						asked partitions with: answered partitions do: [ :question :answer |
								question leaderEpoch < question currentLeaderEpoch ifTrue: [
										answer
											leaderEpoch: -1;
											endOffset: -1 ] ] ].
				response ].
	self readAndCut.
	self assert: (self read: 5) equals: #( 'pear' 'fig' 'kiwi' 'lime' 'date' )
]

{ #category : 'tests' }
KafkaTruncationTest >> testOtherPartitionStays [

	topics add: #( 'nut' 'date' ) to: 'fruits' at: 1.
	self read: 2.
	self readAndCut.
	self read: 4.
	self assert: (consumer partitions collect: [ :each | each position ]) asArray equals: #( 5 2 )
]

{ #category : 'tests - groups' }
KafkaTruncationTest >> testOthersDoNotWaitForABrokerThatIsBehind [
	"Only the partition whose election the broker does not know waits."

	| group |
	group := KafkaFakeGroup on: broker topics: #( 'fruits' ).
	group assign: {
			('fruits' -> 0).
			('fruits' -> 1) }.
	topics
		elect: 'fruits' at: 0;
		add: #( 'pear' ) to: 'fruits' at: 0.
	consumer close.
	consumer := self newReader.
	self read: 1.
	consumer close.
	topics
		fallBehind: 'fruits' at: 0;
		add: #( 'nut' 'date' ) to: 'fruits' at: 1.
	consumer := self newReader.
	self assert: (self read: 2) equals: #( 'nut' 'date' ).
	self assert: (consumer nextWithin: 100 milliSeconds) isNil
]

{ #category : 'tests' }
KafkaTruncationTest >> testSeekIsNotCompared [
	"The user says where to read, and the consumer does not know which leader wrote the record before it."

	self readAndCut.
	consumer seek: 3 partition: 0 of: 'fruits'.
	self assert: (self read: 2) equals: #( 'lime' 'date' )
]

{ #category : 'tests' }
KafkaTruncationTest >> testTopicIsMadeAgain [
	"The epochs of its leaders begin anew. So a lower one does not mean that the broker is behind, and the consumer does not wait."

	topics
		elect: 'fruits' at: 0;
		add: #( 'pear' 'apple' ) to: 'fruits' at: 0.
	self read: 2.
	topics
		createAgain: 'fruits';
		add: #( 'fig' ) to: 'fruits' at: 0.
	self assert: (self read: 1) equals: #( 'fig' )
]
