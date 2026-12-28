"
I exchange random messages, batches of records and keys with the classes of the official client, without a broker. Each side reads the bytes that the other one writes, and must find the same values.

The Java programs also write each value again, and compare the bytes.
"
Class {
	#name : 'KafkaJavaExchangeTest',
	#superclass : 'TestCase',
	#category : 'Kafka-Broker-Checks-Clients',
	#package : 'Kafka-Broker-Checks',
	#tag : 'Clients'
}

{ #category : 'accessing' }
KafkaJavaExchangeTest class >> resources [

	^ { KafkaJavaPrograms }
]

{ #category : 'private' }
KafkaJavaExchangeTest >> assertPharoReads: aFileName with: anExchange [

	anExchange check: (self programs fileNamed: aFileName).
	self assertEmpty: anExchange problems
]

{ #category : 'private' }
KafkaJavaExchangeTest >> codecNames [

	^ #( 'none' 'gzip' 'zstd' 'lz4' 'snappy' )
]

{ #category : 'accessing' }
KafkaJavaExchangeTest >> defaultTimeLimit [

	^ 10 minutes
]

{ #category : 'accessing' }
KafkaJavaExchangeTest >> numberOfValues [
	"For each message in each version."

	^ 200
]

{ #category : 'accessing' }
KafkaJavaExchangeTest >> programs [

	^ KafkaJavaPrograms current
]

{ #category : 'tests' }
KafkaJavaExchangeTest >> testMessages [

	| messages exchange count |
	messages := KafkaDescriptions ofRepository messages.
	count := 0.
	messages do: [ :message | message versions do: [ :version | count := count + self numberOfValues ] ].
	exchange := KafkaMessageExchange on: KafkaDescriptions ofRepository.
	self programs run: ('messages-make /exchange/java-messages {1} 1 {2}' format: {
				 self numberOfValues.
				 (' ' join: (messages collect: [ :each | each name ])) }).
	self assertPharoReads: 'java-messages' with: exchange.
	self assert: exchange lines equals: count.

	exchange write: self numberOfValues to: (self programs fileNamed: 'pharo-messages') seed: 1.
	self assert: ((self programs run: 'messages-check /exchange/pharo-messages') includesSubstring:
			 ('{1} messages of Pharo were read, 0 are wrong' format: { count }))
]

{ #category : 'tests' }
KafkaJavaExchangeTest >> testPartitions [
	"Java chooses the partition of 10,000 random keys, and Pharo has to choose the same."

	| exchange |
	self programs run: 'partitions-make /exchange/java-partitions 10000 1'.
	exchange := KafkaPartitionExchange new.
	self assertPharoReads: 'java-partitions' with: exchange.
	self assert: exchange lines equals: 10000
]

{ #category : 'tests' }
KafkaJavaExchangeTest >> testRecords [
	"In batches, with each codec."

	| exchange batches |
	batches := self numberOfValues * self codecNames size.
	exchange := KafkaRecordExchange new.
	self programs run: ('records-make /exchange/java-records {1} 1 {2}' format: {
				 self numberOfValues.
				 (' ' join: self codecNames) }).
	self assertPharoReads: 'java-records' with: exchange.
	self assert: exchange lines equals: batches.

	exchange
		write: self numberOfValues
		to: (self programs fileNamed: 'pharo-records')
		seed: 1
		codecs: self codecNames.
	self assert: ((self programs run: 'records-check /exchange/pharo-records') includesSubstring:
			 ('{1} batches of Pharo were read, 0 are wrong' format: { batches }))
]
