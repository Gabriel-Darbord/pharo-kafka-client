Class {
	#name : 'KafkaRecordBatchTest',
	#superclass : 'TestCase',
	#category : 'Kafka-Tests-Records',
	#package : 'Kafka-Tests',
	#tag : 'Records'
}

{ #category : 'private' }
KafkaRecordBatchTest >> batchOf: count records: aByteArray [
	"These bytes in the place of the records."

	| writer |
	writer := KafkaWriter new.
	writer
		int64: 0;
		int32: 49 + aByteArray size;
		int32: 0;
		int8: 2;
		uint32: 0;
		int16: 0;
		int32: count - 1;
		int64: 0;
		int64: 0;
		int64: -1;
		int16: -1;
		int32: -1;
		int32: count;
		putBytes: aByteArray.
	^ self withRightChecksum: writer contents
]

{ #category : 'private' }
KafkaRecordBatchTest >> batchWith: codecName [
	"Three records, the last one with a header."

	| writer |
	writer := KafkaRecordBatchWriter new.
	writer codec: (KafkaCodec named: codecName).
	writer
		key: #[ 1 ]
		value: #[ 1 2 3 ]
		headers: #(  )
		timestamp: 1000;
		key: nil
		value: nil
		headers: #(  )
		timestamp: 990;
		key: #[  ]
		value: #[ 9 ]
		headers: {
				('né' -> #[ 5 ]).
				('b' -> nil) }
		timestamp: 1010;
		finish.
	^ writer bytes
]

{ #category : 'private' }
KafkaRecordBatchTest >> controlBatchOfType: type [

	| writer |
	writer := KafkaRecordBatchWriter new.
	writer
		key: {
				0.
				0.
				0.
				type } asByteArray
		value: #[ 0 0 0 0 0 1 ]
		headers: #(  )
		timestamp: 0;
		finish.
	writer bytes at: 23 put: 48.
	^ self withRightChecksum: writer bytes
]

{ #category : 'private' }
KafkaRecordBatchTest >> should: bytes beDamagedWith: aString [

	self
		should: [ (KafkaRecordBatch allIn: bytes topic: 'a' partition: 0) do: [ :each | each records ] ]
		raise: KafkaDamagedData
		whoseDescriptionIncludes: aString
		description: 'The error says what is wrong'
]

{ #category : 'tests' }
KafkaRecordBatchTest >> testBatchesOfTheJavaClient [
	"The program records-make of checks/java wrote the file."

	| exchange |
	exchange := KafkaRecordExchange new.
	exchange check: (KafkaRepository fileAt: #( 'checks' 'samples' 'records.jsonl' )).
	self assertEmpty: exchange problems.
	self assert: exchange lines equals: 24
]

{ #category : 'tests' }
KafkaRecordBatchTest >> testCompressionThatIsNotLoaded [

	self
		should: [ KafkaCodec signalMissing: 'snappy' ]
		raise: KafkaNotSupported
		whoseDescriptionIncludes: 'the group Snappy of BaselineOfKafka'
		description: 'It names the group to load'
]

{ #category : 'tests - damage' }
KafkaRecordBatchTest >> testEachFaultIsAnErrorOfMine [
	"Whatever byte is wrong, with a right checksum."

	#( 'none' 'gzip' ) do: [ :name |
			| bytes |
			bytes := self batchWith: name.
			24 to: bytes size do: [ :index |
					#( 0 127 128 255 ) do: [ :byte |
							| damaged |
							damaged := self withRightChecksum: (bytes copy
									            at: index put: byte;
									            yourself).
							[ (KafkaRecordBatch allIn: damaged) first records ]
								on: KafkaError
								do: [ :error | self deny: error messageText isEmpty ] ] ] ]
]

{ #category : 'tests' }
KafkaRecordBatchTest >> testEndOfATransaction [

	| abort commit |
	abort := (KafkaRecordBatch allIn: (self controlBatchOfType: 0)) first.
	commit := (KafkaRecordBatch allIn: (self controlBatchOfType: 1)) first.
	self assert: abort isControl.
	self assert: abort isAbort.
	self assert: commit isControl.
	self deny: commit isAbort
]

{ #category : 'tests - damage' }
KafkaRecordBatchTest >> testLastBatchCutShortIsLeftOut [

	| one all |
	one := self batchWith: 'none'.
	all := one , one.
	self assert: (KafkaRecordBatch allIn: all) size equals: 2.
	self assert: (KafkaRecordBatch allIn: all allButLast) size equals: 1.
	self assert: (KafkaRecordBatch allIn: (all first: one size + 5)) size equals: 1.
	self assertEmpty: (KafkaRecordBatch allIn: #[  ])
]

{ #category : 'tests - damage' }
KafkaRecordBatchTest >> testLengthOfTwoGigabytes [
	"Of the batch, of a record, of a key, of a header. Nothing is made for them."

	| huge |
	huge := #[ 254 255 255 255 15 ].
	self
		should: ((self batchWith: 'none')
				 replaceFrom: 9
				 to: 12
				 with: #[ 127 255 255 255 ]
				 startingAt: 1;
				 yourself)
		beDamagedWith: 'cut short'.
	self should: (self batchOf: 1 records: huge , #[ 0 0 0 1 1 0 ]) beDamagedWith: '2147483647'.
	self should: (self batchOf: 1 records: #[ 20 0 0 0 ] , huge , #[ 1 0 ]) beDamagedWith: '2147483647'.
	self should: (self batchOf: 1 records: #[ 20 0 0 0 1 1 ] , huge) beDamagedWith: '2147483647'.
	self should: (self batchOf: 16r7FFFFFFF records: #[ 12 0 0 0 1 1 0 ]) beDamagedWith: 'cannot have 2147483647 records'
]

{ #category : 'tests' }
KafkaRecordBatchTest >> testNumbersOfTheProducerCanChange [

	| writer batch |
	writer := KafkaRecordBatchWriter new.
	writer
		key: nil
		value: #[ 1 ]
		headers: #(  )
		timestamp: 0;
		finish.
	#( true false ) do: [ :isTransactional |
			writer
				producerId: 7
				epoch: 2
				sequence: 40
				transactional: isTransactional.
			batch := (KafkaRecordBatch allIn: writer bytes) first.
			self assert: batch producerId equals: 7.
			self assert: batch producerEpoch equals: 2.
			self assert: batch baseSequence equals: 40.
			self assert: batch isTransactional equals: isTransactional.
			self assert: batch records size equals: 1 ]
]

{ #category : 'tests' }
KafkaRecordBatchTest >> testOldFormat [

	| bytes |
	bytes := self batchWith: 'none'.
	bytes at: 17 put: 1.
	self
		should: [ KafkaRecordBatch allIn: bytes ]
		raise: KafkaNotSupported
		whoseDescriptionIncludes: 'the format 1 of records'
		description: 'It names the format'
]

{ #category : 'tests - damage' }
KafkaRecordBatchTest >> testOnlyBatchCutShort [

	self should: (self batchWith: 'none') allButLast beDamagedWith: 'cut short'.
	self should: ((self batchWith: 'none') first: 5) beDamagedWith: 'cut short'
]

{ #category : 'tests' }
KafkaRecordBatchTest >> testReadsWhatItWrites [

	#( 'none' 'gzip' ) do: [ :name |
			| batch records |
			batch := (KafkaRecordBatch allIn: (self batchWith: name) topic: 'a' partition: 1) first.
			self assert: batch recordCount equals: 3.
			self assert: batch lastOffset equals: 2.
			self assert: batch maxTimestamp equals: 1010.
			self assert: batch codec number equals: (KafkaCodec named: name) number.
			records := batch records.
			self assert: (records collect: [ :each | each key ]) equals: {
					#[ 1 ].
					nil.
					#[  ] }.
			self assert: (records collect: [ :each | each value ]) equals: {
					#[ 1 2 3 ].
					nil.
					#[ 9 ] }.
			self assert: (records collect: [ :each | each timestamp ]) equals: #( 1000 990 1010 ).
			self assert: (records collect: [ :each | each offset ]) equals: #( 0 1 2 ).
			self assert: records last headers equals: {
					('né' -> #[ 5 ]).
					('b' -> nil) }.
			self assert: records first topic equals: 'a'.
			self assert: records first partition equals: 1 ]
]

{ #category : 'tests - damage' }
KafkaRecordBatchTest >> testRecordCutShort [

	self should: (self batchOf: 1 records: #[ 14 0 0 0 1 1 0 ]) beDamagedWith: 'has a record that cannot have 7 bytes'.
	self should: (self batchOf: 1 records: #[ 14 0 0 0 1 1 0 0 ]) beDamagedWith: 'length that is wrong'.
	self should: (self batchOf: 1 records: #[ 12 0 0 0 1 1 0 12 ]) beDamagedWith: 'has 1 bytes after its last record'.
	"The value of the first record takes a byte of the second one."
	self should: (self batchOf: 2 records: #[ 14 0 0 0 1 6 5 0 12 0 0 0 1 1 0 ]) beDamagedWith: 'length that is wrong'
]

{ #category : 'tests - damage' }
KafkaRecordBatchTest >> testSmallPacketWithMuchInside [
	"The limit holds before the memory is taken."

	| writer batch |
	writer := KafkaRecordBatchWriter new.
	writer codec: (KafkaCodec named: 'gzip').
	writer
		key: nil
		value: (ByteArray new: 1000000)
		headers: #(  )
		timestamp: 0;
		finish.
	self assert: writer bytes size < 5000.
	batch := (KafkaRecordBatch allIn: writer bytes) first.
	batch maximumUnpackedSize: 100000.
	self
		should: [ batch records ]
		raise: KafkaDamagedData
		whoseDescriptionIncludes: 'more than 100000 bytes'
		description: 'The limit is named'.
	batch maximumUnpackedSize: 2000000.
	self assert: batch records first value size equals: 1000000
]

{ #category : 'tests' }
KafkaRecordBatchTest >> testTimeOfTheBroker [

	| bytes batch |
	bytes := self batchWith: 'none'.
	bytes at: 23 put: 8.
	batch := (KafkaRecordBatch allIn: (self withRightChecksum: bytes)) first.
	self assert: (batch records collect: [ :each | each timestamp ]) equals: #( 1010 1010 1010 ).
	self assert: batch records first hasBrokerTime
]

{ #category : 'tests' }
KafkaRecordBatchTest >> testUnknownCompression [

	| bytes batch |
	bytes := self batchWith: 'none'.
	bytes at: 23 put: 5.
	batch := (KafkaRecordBatch allIn: (self withRightChecksum: bytes)) first.
	self
		should: [ batch records ]
		raise: KafkaNotSupported
		whoseDescriptionIncludes: 'number 5'
		description: 'It names the compression'.
	self should: [ KafkaCodec named: 'lzma' ] raise: KafkaNotSupported
]

{ #category : 'tests - damage' }
KafkaRecordBatchTest >> testWrongChecksum [
	"Each byte after the checksum counts."

	| bytes |
	bytes := self batchWith: 'none'.
	22 to: bytes size do: [ :index |
			| damaged |
			damaged := bytes copy.
			damaged at: index put: ((bytes at: index) bitXor: 1).
			self should: damaged beDamagedWith: 'The batch at offset 0 of a-0 has a wrong checksum' ]
]

{ #category : 'private' }
KafkaRecordBatchTest >> withRightChecksum: aByteArray [
	"For a fault that the checksum does not show."

	| writer |
	writer := KafkaWriter new.
	writer uint32: (KafkaChecksum of: aByteArray from: 22 to: aByteArray size).
	aByteArray
		replaceFrom: 18
		to: 21
		with: writer bytes
		startingAt: 1.
	^ aByteArray
]
