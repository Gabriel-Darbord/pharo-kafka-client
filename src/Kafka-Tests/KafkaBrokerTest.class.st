Class {
	#name : 'KafkaBrokerTest',
	#superclass : 'TestCase',
	#category : 'Kafka-Tests-Connections',
	#package : 'Kafka-Tests',
	#tag : 'Connections'
}

{ #category : 'tests' }
KafkaBrokerTest >> testNoBroker [

	self should: [ KafkaSettings new brokers: '' ] raise: KafkaError
]

{ #category : 'tests' }
KafkaBrokerTest >> testPortIsNeeded [

	self should: [ KafkaBroker fromString: 'localhost' ] raise: KafkaError
]

{ #category : 'tests' }
KafkaBrokerTest >> testRetryDelayGrowsUpToALimit [

	| settings |
	settings := KafkaSettings new.
	self assert: ((settings retryDelayAfter: 1) between: 80 and: 120).
	self assert: ((settings retryDelayAfter: 3) between: 320 and: 480).
	self assert: ((settings retryDelayAfter: 1000) between: 800 and: 1200)
]

{ #category : 'tests' }
KafkaBrokerTest >> testSeveralAddresses [

	| brokers |
	brokers := KafkaBroker allFromString: 'one:9092, two:9093'.
	self assert: (brokers collect: [ :each | each address ] as: Array) equals: #( 'one:9092' 'two:9093' )
]

{ #category : 'tests' }
KafkaBrokerTest >> testWrongPort [

	self should: [ KafkaBroker fromString: 'localhost:abc' ] raise: KafkaError
]
