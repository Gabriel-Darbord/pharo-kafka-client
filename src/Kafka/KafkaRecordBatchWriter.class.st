"
I write a batch of records.

```
writer := KafkaRecordBatchWriter new.
writer codec: (KafkaCodec named: 'gzip').
writer key: nil value: #[ 1 2 3 ] headers: #() timestamp: 0.
writer finish.
writer bytes
```

After #finish I take no more records. Then the number of the producer and the one of the first record can still be set, as often as needed, because the same batch can be sent again under another number.
"
Class {
	#name : 'KafkaRecordBatchWriter',
	#superclass : 'Object',
	#instVars : [
		'codec',
		'records',
		'count',
		'baseTimestamp',
		'maxTimestamp',
		'bytes'
	],
	#category : 'Kafka-Records',
	#package : 'Kafka',
	#tag : 'Records'
}

{ #category : 'accessing' }
KafkaRecordBatchWriter >> bytes [
	"nil before #finish."

	^ bytes
]

{ #category : 'accessing' }
KafkaRecordBatchWriter >> codec: aKafkaCodec [

	codec := aKafkaCodec
]

{ #category : 'accessing' }
KafkaRecordBatchWriter >> count [
	"How many records I have."

	^ count
]

{ #category : 'writing' }
KafkaRecordBatchWriter >> finish [
	"Packs the records and writes the header."

	| packed writer |
	packed := codec pack: records contents.
	writer := KafkaWriter new.
	writer
		int64: 0;
		int32: self headerSize - 12 + packed size;
		int32: -1;
		int8: 2;
		uint32: 0;
		int16: codec number;
		int32: count - 1;
		int64: baseTimestamp;
		int64: maxTimestamp;
		int64: -1;
		int16: -1;
		int32: -1;
		int32: count;
		putBytes: packed.
	bytes := writer contents.
	records := nil.
	self writeChecksum
]

{ #category : 'private' }
KafkaRecordBatchWriter >> headerSize [

	^ 61
]

{ #category : 'initialization' }
KafkaRecordBatchWriter >> initialize [

	super initialize.
	codec := KafkaPlainCodec new.
	records := KafkaWriter new.
	count := 0
]

{ #category : 'writing' }
KafkaRecordBatchWriter >> key: keyBytes value: valueBytes headers: associations timestamp: milliseconds [
	"The values of the headers are bytes too. Answers the place of the record in the batch, from 0."

	| place timeDelta |
	count = 0 ifTrue: [ baseTimestamp := maxTimestamp := milliseconds ].
	place := count.
	timeDelta := milliseconds - baseTimestamp.
	records
		varint: 1 + (KafkaWriter sizeOfVarint: timeDelta) + (KafkaWriter sizeOfVarint: place) + (self sizeOf: keyBytes)
			+ (self sizeOf: valueBytes) + (self sizeOfHeaders: associations);
		uint8: 0;
		varint: timeDelta;
		varint: place.
	self
		put: keyBytes;
		put: valueBytes.
	records varint: associations size.
	associations do: [ :each |
			self
				put: each key utf8Encoded;
				put: each value ].
	maxTimestamp := maxTimestamp max: milliseconds.
	count := count + 1.
	^ place
]

{ #category : 'writing' }
KafkaRecordBatchWriter >> producerId: anInteger epoch: epoch sequence: sequence transactional: aBoolean [
	"The sequence is the number of my first record in its partition."

	| writer |
	writer := KafkaWriter new.
	writer int16: codec number + (aBoolean
			 ifTrue: [ 16 ]
			 ifFalse: [ 0 ]).
	bytes
		replaceFrom: 22
		to: 23
		with: writer bytes
		startingAt: 1.
	writer
		reset;
		int64: anInteger;
		int16: epoch;
		int32: sequence.
	bytes
		replaceFrom: 44
		to: 57
		with: writer bytes
		startingAt: 1.
	self writeChecksum
]

{ #category : 'private' }
KafkaRecordBatchWriter >> put: aByteArrayOrNil [

	aByteArrayOrNil ifNil: [ ^ records varint: -1 ].
	records varint: aByteArrayOrNil size.
	records putBytes: aByteArrayOrNil
]

{ #category : 'accessing' }
KafkaRecordBatchWriter >> size [
	"How many bytes the batch has, before they are packed."

	^ self headerSize + records size
]

{ #category : 'private' }
KafkaRecordBatchWriter >> sizeOf: aByteArrayOrNil [

	^ aByteArrayOrNil ifNil: [ 1 ] ifNotNil: [ (KafkaWriter sizeOfVarint: aByteArrayOrNil size) + aByteArrayOrNil size ]
]

{ #category : 'private' }
KafkaRecordBatchWriter >> sizeOfHeaders: associations [

	^ associations
		  inject: (KafkaWriter sizeOfVarint: associations size)
		  into: [ :sum :each | sum + (self sizeOf: each key utf8Encoded) + (self sizeOf: each value) ]
]

{ #category : 'private' }
KafkaRecordBatchWriter >> writeChecksum [
	"Over all that comes after it."

	| writer |
	writer := KafkaWriter new.
	writer uint32: (KafkaChecksum of: bytes from: 22 to: bytes size).
	bytes
		replaceFrom: 18
		to: 21
		with: writer bytes
		startingAt: 1
]
