"
I write records while the broker is restarted twenty times.
"
Class {
	#name : 'KafkaRestartedBrokerTest',
	#superclass : 'KafkaFailureTestCase',
	#category : 'Kafka-Broker-Checks-Failures',
	#package : 'Kafka-Broker-Checks',
	#tag : 'Failures'
}

{ #category : 'tests' }
KafkaRestartedBrokerTest >> testTwentyRestarts [
	"Every other time without a warning."

	self sendWhile: [
			1 to: 20 do: [ :each |
					self broker restartWith: (each odd
							 ifTrue: [ 'KILL' ]
							 ifFalse: [ 'TERM' ]).
					1 second wait ] ].
	self assertEachIsThereOnce
]
