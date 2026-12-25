"
I am a batch of records on its way to one partition.

My promise gets the offset of my first record when the broker has confirmed me, or the error when it never will. Each KafkaDelivery knows me and the place of its record in me.

- limit: how many bytes I take. Only a record that is larger than this, and that is alone in me, makes me larger;
- isClosed: whether a record had no more room in me. From then on I take none, also when a smaller one would fit, and I do not wait for more;
- sequence: the number of my first record in the partition, nil before I was sent for the first time. When I am sent again I keep it, so the broker sees that it has me already;
- attempts: how often I was sent;
- lastError: why the last attempt failed.
"
Class {
	#name : 'KafkaProducerBatch',
	#superclass : 'Object',
	#instVars : [
		'topic',
		'partition',
		'writer',
		'promise',
		'startTime',
		'attempts',
		'sequence',
		'lastError',
		'size',
		'limit',
		'isClosed'
	],
	#category : 'Kafka-Producer',
	#package : 'Kafka',
	#tag : 'Producer'
}

{ #category : 'instance creation' }
KafkaProducerBatch class >> topic: aString partition: index codec: aKafkaCodec limit: anInteger [

	^ self new
		  setTopic: aString
		  partition: index
		  codec: aKafkaCodec
		  limit: anInteger;
		  yourself
]

{ #category : 'accessing' }
KafkaProducerBatch >> attempts [

	^ attempts
]

{ #category : 'accessing' }
KafkaProducerBatch >> bytes [

	^ writer bytes
]

{ #category : 'adding' }
KafkaProducerBatch >> close [
	"I take no more records."

	isClosed := true
]

{ #category : 'accessing' }
KafkaProducerBatch >> count [

	^ writer count
]

{ #category : 'testing' }
KafkaProducerBatch >> hasRoomFor: recordSize [

	^ isClosed not and: [ self size + recordSize <= limit ]
]

{ #category : 'initialization' }
KafkaProducerBatch >> initialize [

	super initialize.
	writer := KafkaRecordBatchWriter new.
	promise := KafkaPromise new.
	startTime := Time millisecondClockValue.
	isClosed := false.
	attempts := 0
]

{ #category : 'testing' }
KafkaProducerBatch >> isFull [
	"No other record can come, so there is nothing to wait for."

	^ isClosed or: [ self size >= limit ]
]

{ #category : 'adding' }
KafkaProducerBatch >> key: keyBytes value: valueBytes headers: associations timestamp: milliseconds [
	"Answers a KafkaDelivery."

	^ KafkaDelivery batch: self place: (writer
			   key: keyBytes
			   value: valueBytes
			   headers: associations
			   timestamp: milliseconds)
]

{ #category : 'accessing' }
KafkaProducerBatch >> lastError [

	^ lastError
]

{ #category : 'accessing' }
KafkaProducerBatch >> lastError: aKafkaError [

	lastError := aKafkaError
]

{ #category : 'accessing' }
KafkaProducerBatch >> partition [

	^ partition
]

{ #category : 'testing' }
KafkaProducerBatch >> precedes: aKafkaProducerBatch [
	"The sequences begin again at 0 after 2147483647, so the difference counts and not the numbers. Without sequences there is only one batch on its way."

	sequence ifNil: [ ^ true ].
	^ (aKafkaProducerBatch sequence - sequence bitAnd: 16r7FFFFFFF) < 16r40000000
]

{ #category : 'sending' }
KafkaProducerBatch >> prepare [
	"I am about to be sent. The first time I take no more records."

	attempts := attempts + 1.
	size ifNil: [
			size := writer size.
			writer finish ]
]

{ #category : 'printing' }
KafkaProducerBatch >> printOn: aStream [

	super printOn: aStream.
	aStream
		nextPutAll: ' of ';
		print: self count;
		nextPutAll: ' records for ';
		nextPutAll: topic;
		nextPut: $-;
		print: partition
]

{ #category : 'sending' }
KafkaProducerBatch >> producerId: anInteger epoch: epoch sequence: firstSequence transactional: aBoolean [

	sequence := firstSequence.
	writer
		producerId: anInteger
		epoch: epoch
		sequence: firstSequence
		transactional: aBoolean
]

{ #category : 'accessing' }
KafkaProducerBatch >> promise [

	^ promise
]

{ #category : 'accessing' }
KafkaProducerBatch >> sequence [

	^ sequence
]

{ #category : 'initialization' }
KafkaProducerBatch >> setTopic: aString partition: index codec: aKafkaCodec limit: anInteger [

	topic := aString.
	partition := index.
	writer codec: aKafkaCodec.
	limit := anInteger
]

{ #category : 'accessing' }
KafkaProducerBatch >> size [
	"In bytes, before they are packed."

	^ size ifNil: [ writer size ]
]

{ #category : 'accessing' }
KafkaProducerBatch >> startTime [
	"When I got my first record, in milliseconds."

	^ startTime
]

{ #category : 'accessing' }
KafkaProducerBatch >> topic [

	^ topic
]
