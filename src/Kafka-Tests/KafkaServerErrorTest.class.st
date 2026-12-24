Class {
	#name : 'KafkaServerErrorTest',
	#superclass : 'TestCase',
	#category : 'Kafka-Tests-Connections',
	#package : 'Kafka-Tests',
	#tag : 'Connections'
}

{ #category : 'tests' }
KafkaServerErrorTest >> testCodeZeroIsNoError [

	KafkaServerError signalCode: 0
]

{ #category : 'tests' }
KafkaServerErrorTest >> testNameAndText [

	| error |
	error := KafkaServerError code: 6.
	self assert: error name equals: 'NOT_LEADER_OR_FOLLOWER'.
	self assert: (error messageText beginsWith: 'NOT_LEADER_OR_FOLLOWER: ').
	self assert: (KafkaServerError code: 6 text: 'Look elsewhere') messageText equals: 'NOT_LEADER_OR_FOLLOWER: Look elsewhere'.
	self assert: (KafkaServerError code: 6 text: '') messageText equals: error messageText
]

{ #category : 'tests' }
KafkaServerErrorTest >> testUnknownCode [
	"A newer broker can have errors that are not in my table."

	| error |
	error := KafkaServerError code: 9999.
	self assert: error code equals: 9999.
	self deny: error isRetriable.
	self assert: (error messageText includesSubstring: '9999')
]

{ #category : 'tests' }
KafkaServerErrorTest >> testWhatCanBeTriedAgain [

	self assert: (KafkaServerError code: 6) isRetriable.
	self assert: (KafkaServerError code: 6) isMetadataStale.
	self assert: (KafkaServerError code: 7) isRetriable.
	self deny: (KafkaServerError code: 7) isMetadataStale.
	self deny: (KafkaServerError code: 10) isRetriable.
	self assert: KafkaConnectionError new isRetriable.
	self assert: KafkaTimeout new isRetriable.
	self deny: KafkaClosed new isRetriable.
	self deny: KafkaDamagedData new isRetriable.
	self deny: KafkaNotSupported new isRetriable
]
