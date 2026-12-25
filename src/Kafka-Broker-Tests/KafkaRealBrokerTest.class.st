"
I test each kind of client once with a real broker, and with the tools of Java that come with it.
"
Class {
	#name : 'KafkaRealBrokerTest',
	#superclass : 'KafkaBrokerTestCase',
	#category : 'Kafka-Broker-Tests-Brokers',
	#package : 'Kafka-Broker-Tests',
	#tag : 'Brokers'
}

{ #category : 'tests' }
KafkaRealBrokerTest >> testBrokerThatStartsAgain [

	| producer |
	producer := self producer.
	producer send: 'before' to: topic key: 'k'.
	producer flush.
	self broker restart.
	producer send: 'after' to: topic key: 'k'.
	producer flush.
	self assert: (self consumer upToEnd collect: [ :each | each valueString ] as: Array) equals: #( 'before' 'after' )
]

{ #category : 'tests' }
KafkaRealBrokerTest >> testGroupKeepsItsPlace [

	| producer consumer read |
	producer := self producer.
	1 to: 10 do: [ :each | producer send: each printString to: topic key: 'same' ].
	producer flush.
	consumer := self consumerIn: topic.
	read := (1 to: 4) collect: [ :each | consumer next valueString ].
	consumer close.
	self assert: (self administration groupNamed: topic) delay equals: 6.
	consumer := self consumerIn: topic.
	read := read , ((1 to: 6) collect: [ :each | consumer next valueString ]).
	self assert: read equals: ((1 to: 10) collect: [ :each | each printString ])
]

{ #category : 'tests' }
KafkaRealBrokerTest >> testJavaReadsWhatPharoWrites [

	| producer lines |
	producer := self producer.
	producer compression: #gzip.
	1 to: 100 do: [ :each | producer send: each printString to: topic key: 'key ' , each printString ].
	producer flush.
	lines := self broker linesOf: (String streamContents: [ :stream |
				          stream << 'kafka-console-consumer.sh --bootstrap-server localhost:9092 --from-beginning --max-messages 100 --topic '
				          << topic << ' --formatter-property print.key=true --formatter-property key.separator=:' ]).
	self assertCollection: lines hasSameElements: ((1 to: 100) collect: [ :each | 'key {1}:{1}' format: { each } ])
]

{ #category : 'tests' }
KafkaRealBrokerTest >> testMembersShareThePartitions [

	| first second |
	first := self consumerIn: topic.
	first nextWithin: 100 milliSeconds.
	second := self consumerIn: topic.
	[ first partitions size = 2 and: [ second partitions size = 2 ] ] whileFalse: [
			first nextWithin: 100 milliSeconds.
			second nextWithin: 100 milliSeconds ].
	self assert: (self administration groupNamed: topic) members size equals: 2.
	first close.
	[ second partitions size = 4 ] whileFalse: [ second nextWithin: 100 milliSeconds ]
]

{ #category : 'tests' }
KafkaRealBrokerTest >> testPharoReadsWhatJavaWrites [

	| records |
	self broker run: 'seq 1 100 | kafka-console-producer.sh --bootstrap-server localhost:9092 --topic ' , topic.
	records := self consumer upToEnd.
	self
		assertCollection: (records collect: [ :each | each valueString ])
		hasSameElements: ((1 to: 100) collect: [ :each | each printString ])
]

{ #category : 'tests' }
KafkaRealBrokerTest >> testRecordsComeBackAsTheyWere [

	| producer records |
	producer := self producer.
	producer sendRecord: ((KafkaRecord to: topic value: 'café')
			 key: 'k';
			 headerAt: 'from' put: 'Pharo';
			 yourself).
	producer send: #[ 0 255 ] to: topic key: 'k'.
	producer send: nil to: topic key: 'k'.
	producer flush.
	records := self consumer upToEnd.
	self assert: (records collect: [ :each | each value ] as: Array) equals: {
			'café' utf8Encoded.
			#[ 0 255 ].
			nil }.
	self assert: (records collect: [ :each | each offset ] as: Array) equals: #( 0 1 2 ).
	records do: [ :each | self assert: each keyString equals: 'k' ].
	self assert: (records first headerStringAt: 'from') equals: 'Pharo'
]

{ #category : 'tests' }
KafkaRealBrokerTest >> testTopicsAreListedAndDeleted [

	| administration |
	administration := self administration.
	self assert: (administration topicNamed: topic) partitions size equals: 4.
	self assert: (administration topics anySatisfy: [ :each | each name = topic ]).
	administration deleteTopic: topic.
	administration topics do: [ :each | self deny: each name equals: topic ]
]

{ #category : 'tests' }
KafkaRealBrokerTest >> testTransactionThatIsGivenUpIsNotRead [

	| producer consumer |
	producer := self producer.
	producer transactionalId: topic.
	self
		should: [
				producer inTransaction: [
						producer send: 'given up' to: topic key: 'k'.
						producer flush.
						self error: 'the block fails' ] ]
		raise: Error
		whoseDescriptionIncludes: 'the block fails'
		description: 'The error of the block leaves it'.
	producer inTransaction: [ producer send: 'kept' to: topic key: 'k' ].
	consumer := self consumer.
	consumer readsCommitted: true.
	self assert: (consumer upToEnd collect: [ :each | each valueString ] as: Array) equals: #( 'kept' ).
	self assert: (self consumer upToEnd collect: [ :each | each valueString ] as: Array) equals: #( 'given up' 'kept' )
]

{ #category : 'tests' }
KafkaRealBrokerTest >> testTransactionWithALostRecordIsNotRead [
	"The broker refuses a record of 2 MB. The block catches the error, and still the other record can not be read alone."

	| producer consumer |
	producer := self producer.
	producer transactionalId: topic.
	self
		should: [
				producer inTransaction: [
						producer send: 'minus 10' to: topic key: 'k'.
						producer flush.
						producer send: (ByteArray new: 2 * 1024 * 1024) to: topic key: 'k'.
						[ producer flush ]
							on: KafkaError
							do: [ "The block goes on" ] ] ]
		raise: KafkaServerError
		whoseDescriptionIncludes: 'MESSAGE_TOO_LARGE'
		description: 'The error of the record'.
	producer inTransaction: [ producer send: 'kept' to: topic key: 'k' ].
	consumer := self consumer.
	consumer readsCommitted: true.
	self assert: (consumer upToEnd collect: [ :each | each valueString ] as: Array) equals: #( 'kept' )
]
