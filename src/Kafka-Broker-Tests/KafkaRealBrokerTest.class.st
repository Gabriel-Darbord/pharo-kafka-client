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
KafkaRealBrokerTest >> testPatternLeavesOutInternalTopics [
	"The coordinator gives them to the consumer. The answer about the groups shows it."

	| consumer first |
	self producer
		send: 'greeting' to: topic;
		flush.
	first := self consumerIn: topic , '-first'.
	self assert: first next valueString equals: 'greeting'.
	first close.
	consumer := self closeAfterwards:
		            (KafkaConsumer on: self broker address group: topic topicsMatching: '__consumer_offsets|' , topic).
	self assert: consumer next valueString equals: 'greeting'.
	self waitUntil: [
			self assert: (consumer nextWithin: 100 milliSeconds) isNil.
			(self administration groupNamed: topic) members first partitions anySatisfy: [ :each | each key = '__consumer_offsets' ] ].
	self assert: (consumer partitions collect: [ :each | each topic ]) asSet asArray equals: { topic }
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
KafkaRealBrokerTest >> testSettingThatIsWrong [

	self
		should: [ self administration changeSettings: { ('retention.ms' -> 'long') } asDictionary of: topic ]
		raise: KafkaServerError
		whoseDescriptionIncludes: 'INVALID_CONFIG'
		description: 'The broker says why'
]

{ #category : 'tests' }
KafkaRealBrokerTest >> testSettingsAreThoseThatJavaSees [
	"A line of the tool is, as in: retention.ms=1000 sensitive=false synonyms={...}"

	| administration seen |
	administration := self administration.
	administration
		changeSettings: {
				('retention.ms' -> 3600000).
				('cleanup.policy' -> 'compact,delete') } asDictionary
		of: topic;
		changeSettings: {
				('cleanup.policy' -> nil).
				('max.message.bytes' -> 2000) } asDictionary
		of: topic.
	self waitUntil: [ (administration settingsOf: topic) at: 'max.message.bytes' ifPresent: [ :each | each isOfTopic ] ].
	seen := (self broker linesOf:
		         'kafka-configs.sh --bootstrap-server localhost:9092 --describe --all --entity-type topics --entity-name ' , topic)
		        select: [ :each | each includesSubstring: ' sensitive=' ]
		        thenCollect: [ :each | (each copyUpToSubstring: ' sensitive=') trim ].
	self
		assertCollection:
		((administration settingsOf: topic) associations collect: [ :each | '{1}={2}' format: { each key. (each value value ifNil: [ 'null' ]) } ])
		hasSameElements: seen.
	self
		assertCollection: ((administration settingsOf: topic) select: [ :each | each isOfTopic ]) keys
		hasSameElements: #( 'retention.ms' 'max.message.bytes' )
]

{ #category : 'tests' }
KafkaRealBrokerTest >> testTopicGrows [
	"The clients that work already find the new partitions, once they ask again where the partitions are."

	| producer alone member administration lines |
	administration := self administration.
	producer := self producer.
	alone := self consumer.
	member := self consumerIn: topic.
	{
		producer.
		alone.
		member } do: [ :each | each settings metadataAge: 1 second ].
	producer send: 'before' to: topic key: 'k'.
	self assert: alone next valueString equals: 'before'.
	self assert: member next valueString equals: 'before'.

	self assert: (administration growTopic: topic to: 7) partitions size equals: 7.
	lines := self broker linesOf: 'kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic ' , topic.
	self assert: (lines count: [ :each | each includesSubstring: 'Leader:' ]) equals: 7.
	self waitUntil: [
			producer send: 'more' to: topic key: nil.
			producer flush.
			alone nextWithin: 100 milliSeconds.
			member nextWithin: 100 milliSeconds.
			alone partitions size = 7 and: [ member partitions size = 7 ] ].

	producer sendRecord: ((KafkaRecord to: topic value: 'after')
			 partition: 6;
			 yourself).
	producer flush.
	{
		alone.
		member } do: [ :each |
		self waitUntil: [ (each nextWithin: 100 milliSeconds) ifNil: [ false ] ifNotNil: [ :record | record valueString = 'after' ] ] ]
]

{ #category : 'tests' }
KafkaRealBrokerTest >> testTopicOfAPatternIsDeleted [
	"A record of it is read and not committed. The other topic is read on, and nobody waits for the one that is gone."

	| names administration producer consumer longest |
	names := #( 1 2 ) collect: [ :each |
			         '{1}-p-{2}' format: {
					         topic.
					         each } ].
	administration := self administration.
	producer := self producer.
	names do: [ :each |
			administration createTopic: each partitions: 1.
			producer send: 'first' to: each ].
	producer flush.
	consumer := self closeAfterwards: (KafkaConsumer on: self broker address group: topic topicsMatching: topic , '-p-.*').
	consumer commitInterval: 1 hour.
	2 timesRepeat: [ consumer next ].
	administration deleteTopic: names last.
	longest := 0 seconds.
	self waitUntil: [
			producer send: 'more' to: names first.
			longest := longest max: [ consumer nextWithin: 200 milliSeconds ] timeToRun.
			(consumer partitions collect: [ :each | each topic ]) asArray = { names first } ].
	producer send: 'last' to: names first.
	self waitUntil: [ (consumer nextWithin: 100 milliSeconds) ifNil: [ false ] ifNotNil: [ :record | record valueString = 'last' ] ].
	self assert: longest < 10 seconds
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
