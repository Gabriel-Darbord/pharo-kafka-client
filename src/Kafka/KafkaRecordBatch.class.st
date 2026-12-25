"
I am a batch of records as the broker keeps it. A batch has one header, one checksum and one compression for all its records.

```
(KafkaRecordBatch allIn: bytes topic: 'greetings' partition: 0)
	flatCollect: [ :batch | batch records ]
```

The bytes can come from anywhere, so I trust none of the lengths. The checksum is verified before the records are read, and what is unpacked may not have more than maximumUnpackedSize bytes.

I read the format that Apache Kafka writes since its version 0.11. A broker of today has no other one.

- baseOffset: the offset of my first record;
- baseSequence: the number that the producer gave to my first record, -1 when it is not idempotent;
- start, stop: where my records are in bytes, packed or not.
"
Class {
	#name : 'KafkaRecordBatch',
	#superclass : 'Object',
	#instVars : [
		'topic',
		'partition',
		'baseOffset',
		'leaderEpoch',
		'attributes',
		'lastOffsetDelta',
		'baseTimestamp',
		'maxTimestamp',
		'producerId',
		'producerEpoch',
		'baseSequence',
		'recordCount',
		'bytes',
		'start',
		'stop',
		'maximumUnpackedSize'
	],
	#category : 'Kafka-Records',
	#package : 'Kafka',
	#tag : 'Records'
}

{ #category : 'instance creation' }
KafkaRecordBatch class >> allIn: aByteArray [

	^ self allIn: aByteArray topic: nil partition: nil
]

{ #category : 'instance creation' }
KafkaRecordBatch class >> allIn: aByteArray topic: aString partition: index [

	| batches |
	batches := OrderedCollection new.
	self
		allIn: aByteArray
		topic: aString
		partition: index
		do: [ :each | batches add: each ].
	^ batches
]

{ #category : 'instance creation' }
KafkaRecordBatch class >> allIn: aByteArray topic: aString partition: index do: aBlock [
	"A broker cuts its answer at the size that the client asked for, so the last batch can be cut short. I leave it out. When it is the only one, nobody can go on from there, and that is an error."

	| reader isEmpty |
	reader := KafkaReader on: aByteArray.
	isEmpty := true.
	[ self isWholeBatchNext: reader ] whileTrue: [
			aBlock value: (self new
					 setTopic: aString partition: index;
					 readFrom: reader;
					 yourself).
			isEmpty := false ].
	(isEmpty and: [ reader atEnd not ]) ifTrue: [
		KafkaDamagedData signal: ('A batch of records is cut short after {1} bytes' format: { aByteArray size }) ]
]

{ #category : 'accessing' }
KafkaRecordBatch class >> defaultMaximumUnpackedSize [

	^ 100 * 1024 * 1024
]

{ #category : 'testing' }
KafkaRecordBatch class >> isWholeBatchIn: aByteArray [

	^ self isWholeBatchNext: (KafkaReader on: aByteArray)
]

{ #category : 'private' }
KafkaRecordBatch class >> isWholeBatchNext: aReader [

	| head |
	aReader remaining < 12 ifTrue: [ ^ false ].
	head := KafkaReader on: aReader bytes from: aReader position + 8 to: aReader position + 11.
	^ head int32 <= (aReader remaining - 12)
]

{ #category : 'accessing' }
KafkaRecordBatch >> baseOffset [

	^ baseOffset
]

{ #category : 'accessing' }
KafkaRecordBatch >> baseSequence [

	^ baseSequence
]

{ #category : 'reading' }
KafkaRecordBatch >> bytesFrom: aReader [
	"-1 is nil."

	| size |
	size := aReader varint.
	^ size = -1 ifFalse: [ aReader next: size ]
]

{ #category : 'accessing' }
KafkaRecordBatch >> codec [

	^ KafkaCodec numbered: (attributes bitAnd: 7)
]

{ #category : 'errors' }
KafkaRecordBatch >> damaged: aString with: anObject [

	KafkaDamagedData signal: ('The batch at offset {1} of {2} {3}' format: {
				 baseOffset.
				 self placeName.
				 (aString format: { anObject }) })
]

{ #category : 'testing' }
KafkaRecordBatch >> hasBrokerTime [

	^ attributes anyMask: 8
]

{ #category : 'reading' }
KafkaRecordBatch >> headersFrom: aReader [
	"Each one has at least two bytes, which bounds how many there can be."

	| count |
	count := aReader varint.
	count = 0 ifTrue: [ ^ #(  ) ].
	(count between: 0 and: aReader remaining // 2) ifFalse: [ self damaged: 'has a record that cannot have {1} headers' with: count ].
	^ (1 to: count) collect: [ :index |
			  | name |
			  name := (aReader stringOfSize: aReader varint) ifNil: [ self damaged: 'has a header without a name' with: nil ].
			  name -> (self bytesFrom: aReader) ]
]

{ #category : 'initialization' }
KafkaRecordBatch >> initialize [

	super initialize.
	maximumUnpackedSize := self class defaultMaximumUnpackedSize
]

{ #category : 'testing' }
KafkaRecordBatch >> isAbort [
	"Whether I mark the end of a transaction that was given up. The key of my record has a version and a type, and 0 is the type for that. The broker can have cleaned the record away."

	^ self isControl and: [
			  recordCount > 0 and: [
					  | key |
					  key := self records first key.
					  key size >= 4 and: [ (key at: 3) = 0 and: [ (key at: 4) = 0 ] ] ] ]
]

{ #category : 'testing' }
KafkaRecordBatch >> isControl [
	"Whether the broker wrote me, to mark the end of a transaction. My records are not for the user."

	^ attributes anyMask: 32
]

{ #category : 'testing' }
KafkaRecordBatch >> isTransactional [

	^ attributes anyMask: 16
]

{ #category : 'accessing' }
KafkaRecordBatch >> lastOffset [
	"It can be greater than the one of the last record that is left, when the broker has cleaned the topic."

	^ baseOffset + lastOffsetDelta
]

{ #category : 'accessing' }
KafkaRecordBatch >> leaderEpoch [

	^ leaderEpoch
]

{ #category : 'accessing' }
KafkaRecordBatch >> maxTimestamp [

	^ maxTimestamp
]

{ #category : 'accessing' }
KafkaRecordBatch >> maximumUnpackedSize: anInteger [

	maximumUnpackedSize := anInteger
]

{ #category : 'private' }
KafkaRecordBatch >> placeName [

	^ topic ifNil: [ 'an unknown partition' ] ifNotNil: [
			  '{1}-{2}' format: {
					  topic.
					  partition } ]
]

{ #category : 'printing' }
KafkaRecordBatch >> printOn: aStream [

	super printOn: aStream.
	aStream
		nextPutAll: ' of ';
		print: recordCount;
		nextPutAll: ' records at offset ';
		print: baseOffset
]

{ #category : 'accessing' }
KafkaRecordBatch >> producerEpoch [

	^ producerEpoch
]

{ #category : 'accessing' }
KafkaRecordBatch >> producerId [

	^ producerId
]

{ #category : 'reading' }
KafkaRecordBatch >> readFrom: aReader [
	"The whole batch is there. Its header is read, and its checksum is verified."

	| length magic checksum first |
	baseOffset := aReader int64.
	length := aReader int32.
	length < 49 ifTrue: [ self damaged: 'has a length of only {1} bytes' with: length ].
	first := aReader position.
	leaderEpoch := aReader int32.
	magic := aReader int8.
	magic = 2 ifFalse: [
			KafkaNotSupported signal:
				('The batch at offset {1} of {2} has the format {3} of records, and this client reads only the format 2, which is written since Apache Kafka 0.11'
					 format: {
							 baseOffset.
							 self placeName.
							 magic }) ].
	checksum := aReader uint32.
	bytes := aReader bytes.
	stop := first + length - 1.
	(KafkaChecksum of: bytes from: aReader position to: stop) = checksum ifFalse: [ self damaged: 'has a wrong checksum' with: nil ].
	attributes := aReader int16.
	lastOffsetDelta := aReader int32.
	baseTimestamp := aReader int64.
	maxTimestamp := aReader int64.
	producerId := aReader int64.
	producerEpoch := aReader int16.
	baseSequence := aReader int32.
	recordCount := aReader int32.
	start := aReader position.
	aReader skip: stop - start + 1
]

{ #category : 'accessing' }
KafkaRecordBatch >> recordCount [

	^ recordCount
]

{ #category : 'reading' }
KafkaRecordBatch >> recordFrom: aReader [

	| size end record timestamp |
	size := aReader varint.
	(size between: 6 and: aReader remaining) ifFalse: [ self damaged: 'has a record that cannot have {1} bytes' with: size ].
	end := aReader position + size.
	aReader skip: 1.
	record := KafkaRecord new.
	timestamp := baseTimestamp + aReader varlong.
	self hasBrokerTime ifTrue: [
			record hasBrokerTime: true.
			timestamp := maxTimestamp ].
	record
		topic: topic;
		partition: partition;
		timestamp: timestamp;
		offset: baseOffset + aReader varint;
		key: (self bytesFrom: aReader);
		value: (self bytesFrom: aReader);
		headers: (self headersFrom: aReader).
	aReader position = end ifFalse: [ self damaged: 'has a record with a length that is wrong: {1}' with: size ].
	^ record
]

{ #category : 'reading' }
KafkaRecordBatch >> records [

	| reader records |
	reader := self codec
		          readerOn: bytes
		          from: start
		          to: stop
		          maximumSize: maximumUnpackedSize.
	(recordCount between: 0 and: reader remaining // self smallestRecordSize) ifFalse: [
		self damaged: 'cannot have {1} records' with: recordCount ].
	records := Array new: recordCount.
	1 to: recordCount do: [ :index | records at: index put: (self recordFrom: reader) ].
	reader atEnd ifFalse: [ self damaged: 'has {1} bytes after its last record' with: reader remaining ].
	^ records
]

{ #category : 'initialization' }
KafkaRecordBatch >> setTopic: aString partition: index [

	topic := aString.
	partition := index
]

{ #category : 'private' }
KafkaRecordBatch >> smallestRecordSize [
	"The length, the attributes, two differences, no key, no value and no header, one byte for each."

	^ 7
]
