Class {
	#name : 'KafkaPromiseTest',
	#superclass : 'TestCase',
	#category : 'Kafka-Tests-Connections',
	#package : 'Kafka-Tests',
	#tag : 'Connections'
}

{ #category : 'tests' }
KafkaPromiseTest >> testErrorIsSignalledToEachThatWaits [

	| promise |
	promise := KafkaPromise failed: (KafkaServerError code: 3).
	2 timesRepeat: [
			self
				should: [ promise wait ]
				raise: KafkaServerError
				whoseDescriptionIncludes: 'UNKNOWN_TOPIC_OR_PARTITION'
				description: 'The same error each time' ]
]

{ #category : 'tests' }
KafkaPromiseTest >> testOnlyTheFirstTimeCounts [

	| promise |
	promise := KafkaPromise value: 1.
	promise
		value: 2;
		fail: KafkaClosed new.
	self assert: promise wait equals: 1.
	self assert: promise error isNil
]

{ #category : 'tests' }
KafkaPromiseTest >> testSeveralCanWait [

	| promise results ended |
	promise := KafkaPromise new.
	results := OrderedCollection new.
	ended := Semaphore new.
	4 timesRepeat: [
			[
				results add: promise wait.
				ended signal ] fork ].
	Processor yield.
	promise value: 5.
	4 timesRepeat: [ self deny: (ended waitTimeoutSeconds: 5) ].
	self assert: results asArray equals: #( 5 5 5 5 )
]

{ #category : 'tests' }
KafkaPromiseTest >> testValue [

	| promise |
	promise := KafkaPromise new.
	[ promise value: 3 ] fork.
	self assert: promise wait equals: 3.
	self assert: promise isDone.
	self deny: promise isFailed
]

{ #category : 'tests' }
KafkaPromiseTest >> testWaitForSomeTimeOnly [

	| promise |
	promise := KafkaPromise new.
	self should: [ promise wait: 10 milliSeconds ] raise: KafkaTimeout.
	promise value: 4.
	self assert: (promise wait: 10 milliSeconds) equals: 4
]

{ #category : 'tests' }
KafkaPromiseTest >> testWhenDone [

	| promise seen |
	seen := OrderedCollection new.
	promise := KafkaPromise new.
	promise whenDone: [ :each | seen add: each value ].
	self assertEmpty: seen.
	promise value: 7.
	promise whenDone: [ :each | seen add: each value + 1 ].
	self assert: seen asArray equals: #( 7 8 )
]
