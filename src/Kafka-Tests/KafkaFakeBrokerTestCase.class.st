"
I give each test a KafkaFakeBroker that listens on this computer, and stop it afterwards.
"
Class {
	#name : 'KafkaFakeBrokerTestCase',
	#superclass : 'TestCase',
	#instVars : [
		'broker'
	],
	#category : 'Kafka-Tests-Connections',
	#package : 'Kafka-Tests',
	#tag : 'Connections'
}

{ #category : 'private' }
KafkaFakeBrokerTestCase >> assert: aBlock becomesTrueWithin: aDuration [

	| end |
	end := Time millisecondClockValue + aDuration asMilliSeconds.
	[ aBlock value or: [ Time millisecondClockValue > end ] ] whileFalse: [ 10 milliSeconds wait ].
	self assert: aBlock value
]

{ #category : 'private' }
KafkaFakeBrokerTestCase >> kafkaBroker [

	^ KafkaBroker fromString: broker address
]

{ #category : 'running' }
KafkaFakeBrokerTestCase >> setUp [

	super setUp.
	broker := KafkaFakeBroker new.
	broker start
]

{ #category : 'running' }
KafkaFakeBrokerTestCase >> tearDown [

	broker ifNotNil: [ broker stop ].
	super tearDown
]
