"
I compare the batches of records of Pharo with those of the Java client. Both sides read files of the same form, with one JSON object on each line.

```
exchange := KafkaRecordExchange new.
exchange write: 200 to: 'pharo.jsonl' asFileReference seed: 1 codecs: #( 'none' 'gzip' ).
exchange check: 'java.jsonl' asFileReference.
exchange problems
```

The Java side is in checks/java, in the programs records-make and records-check. The bytes are the same only without compression, because two programs that compress seldom make the same choices.
"
Class {
	#name : 'KafkaRecordExchange',
	#superclass : 'Object',
	#instVars : [
		'problems',
		'lines'
	],
	#category : 'Kafka-Checks-Records',
	#package : 'Kafka-Checks',
	#tag : 'Records'
}

{ #category : 'private' }
KafkaRecordExchange >> are: records like: dictionaries [

	records size = dictionaries size ifFalse: [ ^ false ].
	^ (1 to: records size) allSatisfy: [ :index | self is: (records at: index) like: (dictionaries at: index) ]
]

{ #category : 'private' }
KafkaRecordExchange >> bytesFor: aDictionary [

	| writer |
	writer := KafkaRecordBatchWriter new.
	writer codec: (KafkaCodec named: (aDictionary at: #codec)).
	(aDictionary at: #records) do: [ :each |
			writer
				key: (self bytesOf: (each at: #key))
				value: (self bytesOf: (each at: #value))
				headers: (self headersOf: each)
				timestamp: (each at: #timestamp) ].
	writer
		finish;
		producerId: (aDictionary at: #producerId)
		epoch: (aDictionary at: #producerEpoch)
		sequence: (aDictionary at: #baseSequence)
		transactional: (aDictionary at: #transactional).
	^ writer bytes
]

{ #category : 'private' }
KafkaRecordExchange >> bytesOf: aStringOrNil [

	^ aStringOrNil ifNotNil: [ aStringOrNil base64Decoded asByteArray ]
]

{ #category : 'operations' }
KafkaRecordExchange >> check: aFileReference [

	aFileReference readStreamDo: [ :stream |
			[ stream atEnd ] whileFalse: [
					| line |
					line := STONJSON fromString: stream nextLine.
					lines := lines + 1.
					(self problemOf: line) ifNotNil: [ :problem | problems at: problem ifAbsentPut: [ line ] ] ] ]
]

{ #category : 'private' }
KafkaRecordExchange >> headersOf: aDictionary [

	^ (aDictionary at: #headers) collect: [ :each | each first -> (self bytesOf: each second) ]
]

{ #category : 'initialization' }
KafkaRecordExchange >> initialize [

	super initialize.
	problems := OrderedDictionary new.
	lines := 0
]

{ #category : 'private' }
KafkaRecordExchange >> is: aKafkaRecord like: aDictionary [

	^ aKafkaRecord timestamp = (aDictionary at: 'timestamp') and: [
			  aKafkaRecord key = (self bytesOf: (aDictionary at: 'key')) and: [
					  aKafkaRecord value = (self bytesOf: (aDictionary at: 'value')) and: [
						  aKafkaRecord headers asArray = (self headersOf: aDictionary) asArray ] ] ]
]

{ #category : 'private' }
KafkaRecordExchange >> isHeaderOf: aKafkaRecordBatch like: aDictionary [

	^ aKafkaRecordBatch producerId = (aDictionary at: 'producerId') and: [
			  aKafkaRecordBatch producerEpoch = (aDictionary at: 'producerEpoch') and: [
					  aKafkaRecordBatch baseSequence = (aDictionary at: 'baseSequence') and: [
							  aKafkaRecordBatch isTransactional = (aDictionary at: 'transactional') and: [
									  aKafkaRecordBatch baseOffset = (aDictionary at: 'baseOffset') and: [
										  aKafkaRecordBatch leaderEpoch = (aDictionary at: 'leaderEpoch') ] ] ] ] ]
]

{ #category : 'private' }
KafkaRecordExchange >> isWrittenAs: bytes from: aDictionary [
	"The offset and the epoch of the leader are not mine to write. All that comes after them must be the same."

	| written |
	written := self bytesFor: aDictionary.
	^ written size = bytes size and: [ (written allButFirst: 16) = (bytes allButFirst: 16) ]
]

{ #category : 'private' }
KafkaRecordExchange >> jsonBytesFrom: values [
	"Sometimes nil, sometimes many bytes that are easy to pack, sometimes many that are not."

	(values onceIn: 20) ifTrue: [ ^ nil ].
	(values onceIn: 20) ifTrue: [ ^ (ByteArray new: (values upTo: 20000) withAll: (values upTo: 255)) base64Encoded ].
	(values onceIn: 200) ifTrue: [ ^ (values bytes: (values upTo: 100000)) base64Encoded ].
	^ values bytes base64Encoded
]

{ #category : 'private' }
KafkaRecordExchange >> lineFor: codecName from: values [

	| line isIdempotent |
	line := OrderedDictionary new.
	isIdempotent := values onceIn: 2.
	line
		at: #codec put: codecName;
		at: #producerId put: (isIdempotent
				 ifTrue: [ values upTo: 1 << 62 ]
				 ifFalse: [ -1 ]);
		at: #producerEpoch put: (isIdempotent
				 ifTrue: [ values upTo: 32767 ]
				 ifFalse: [ -1 ]);
		at: #baseSequence put: (isIdempotent
				 ifTrue: [ values upTo: 1 << 30 ]
				 ifFalse: [ -1 ]);
		at: #transactional put: (isIdempotent and: [ values onceIn: 2 ]);
		at: #baseOffset put: 0;
		at: #leaderEpoch put: -1;
		at: #records put: (self recordsFrom: values).
	^ line
		  at: #bytes put: (self bytesFor: line) base64Encoded;
		  yourself
]

{ #category : 'accessing' }
KafkaRecordExchange >> lines [
	"How many lines I have checked."

	^ lines
]

{ #category : 'private' }
KafkaRecordExchange >> problemOf: aDictionary [
	"nil when the line is right."

	| bytes batches batch records codec |
	codec := aDictionary at: 'codec'.
	bytes := (aDictionary at: 'bytes') base64Decoded asByteArray.
	[
		batches := KafkaRecordBatch allIn: bytes.
		batch := batches first.
		records := batch records ]
		on: KafkaError
		do: [ :error |
				^ '{1}, Pharo cannot read it: {2}' format: {
						  codec.
						  error messageText } ].
	batches size = 1 ifFalse: [ ^ codec , ', there is more than one batch' ].
	(self isHeaderOf: batch like: aDictionary) ifFalse: [ ^ codec , ', Pharo reads another header' ].
	(self are: records like: (aDictionary at: 'records')) ifFalse: [ ^ codec , ', Pharo reads other records' ].
	^ (codec ~= 'none' or: [ self isWrittenAs: bytes from: aDictionary ]) ifFalse: [ 'Pharo writes other bytes' ]
]

{ #category : 'accessing' }
KafkaRecordExchange >> problems [

	^ problems
]

{ #category : 'private' }
KafkaRecordExchange >> recordsFrom: values [

	| time |
	time := values upTo: (1 bitShift: (values upTo: 60)).
	^ (1 to: (values upTo: ((values onceIn: 10)
				     ifTrue: [ 300 ]
				     ifFalse: [ 6 ]))) collect: [ :index |
			  OrderedDictionary new
				  at: #timestamp put: (time - 500 + (values upTo: 2000) max: 0);
				  at: #key put: (self jsonBytesFrom: values);
				  at: #value put: (self jsonBytesFrom: values);
				  at: #headers put: ((1 to: ((values upTo: 8) - 5 max: 0)) collect: [ :each |
								   {
									   values string.
									   (self jsonBytesFrom: values) } ]);
				  yourself ]
]

{ #category : 'operations' }
KafkaRecordExchange >> write: count to: aFileReference seed: anInteger codecs: names [
	"So many random batches with each compression."

	| values |
	values := KafkaRandomValues seed: anInteger.
	aFileReference ensureDelete.
	aFileReference writeStreamDo: [ :stream |
			names do: [ :name |
					count timesRepeat: [
							STONJSON put: (self lineFor: name from: values) onStream: stream.
							stream lf ] ] ]
]
