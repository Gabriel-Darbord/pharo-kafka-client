"
I write records while something happens to the brokers. The tools of Java then count: each record that was confirmed is there once, and in its order.

Four processes share one producer. The records of one process have the same key, and their numbers go up.

- sent: from each key to how many of its records were confirmed.
"
Class {
	#name : 'KafkaFailureTestCase',
	#superclass : 'KafkaBrokerTestCase',
	#instVars : [
		'sent'
	],
	#category : 'Kafka-Broker-Checks-Failures',
	#package : 'Kafka-Broker-Checks',
	#tag : 'Failures'
}

{ #category : 'testing' }
KafkaFailureTestCase class >> isAbstract [

	^ self == KafkaFailureTestCase
]

{ #category : 'private' }
KafkaFailureTestCase >> assertEachIsThereOnce [

	| offsets count lines numbers |
	offsets := self broker linesOf: ('kafka-get-offsets.sh --bootstrap-server {1} --topic {2}' format: {
				            self broker innerAddress.
				            topic }).
	count := offsets sumNumbers: [ :each | (each splitOn: $:) last asInteger ].
	self assert: count equals: sent values sum.
	lines := self broker linesOf:
		         ('kafka-console-consumer.sh --bootstrap-server {1} --from-beginning --max-messages {2} --topic {3} --formatter-property print.key=true'
			          format: {
					          self broker innerAddress.
					          count.
					          topic }).
	numbers := lines groupedBy: [ :each | each first asString ].
	sent keysAndValuesDo: [ :key :last |
			self
				assert: ((numbers at: key) collect: [ :each | (each copyAfter: Character tab) asInteger ] as: Array)
				equals: (1 to: last) asArray ]
]

{ #category : 'accessing' }
KafkaFailureTestCase >> defaultTimeLimit [

	^ 10 minutes
]

{ #category : 'private' }
KafkaFailureTestCase >> sendWhile: aBlock [
	"About 2,000 records in a second. None may fail: the producer goes on for two minutes."

	| producer isDone ended |
	producer := self producer.
	isDone := false.
	ended := Semaphore new.
	sent := Dictionary new.
	#( 'a' 'b' 'c' 'd' ) do: [ :key |
			[
				| count |
				count := 0.
				[ isDone ] whileFalse: [
						5 timesRepeat: [
								count := count + 1.
								producer send: count printString to: topic key: key ].
						10 milliSeconds wait ].
				sent at: key put: count.
				ended signal ] fork ].
	aBlock ensure: [ isDone := true ].
	4 timesRepeat: [ ended wait ].
	producer flush
]
