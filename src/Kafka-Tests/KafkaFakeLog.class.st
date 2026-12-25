"
I keep the records that a KafkaFakeBroker gets, and check the numbers of a producer as a real broker does.

```
log := KafkaFakeLog on: broker topics: #( 'fruits' ) partitions: 2.
log refuse: [ :batch | 6 ].
log valuesOf: 'fruits' at: 0
```

- records: from the name of a topic and a partition to its KafkaRecord objects;
- states: from a topic, a partition and a producer to its epoch and its last batches;
- refusal: a block that gets each batch before it is written, and answers the code of an error or nil;
- loss: a block that gets each batch after it was written, and answers whether the answer gets lost.
"
Class {
	#name : 'KafkaFakeLog',
	#superclass : 'Object',
	#instVars : [
		'broker',
		'guard',
		'names',
		'records',
		'states',
		'nextProducerId',
		'refusal',
		'loss'
	],
	#category : 'Kafka-Tests-Connections',
	#package : 'Kafka-Tests',
	#tag : 'Connections'
}

{ #category : 'instance creation' }
KafkaFakeLog class >> on: aKafkaFakeBroker topics: names partitions: count [

	^ self new
		  setBroker: aKafkaFakeBroker topics: names partitions: count;
		  yourself
]

{ #category : 'private' }
KafkaFakeLog >> answerTo: aKafkaRecordBatch at: aPlace [

	| answer code log |
	answer := KafkaProduceResponsePartitionProduce new.
	code := refusal cull: aKafkaRecordBatch.
	code ifNil: [
			(self offsetOf: aKafkaRecordBatch at: aPlace) ifNotNil: [ :known |
					^ answer
						  baseOffset: known;
						  yourself ].
			code := self checkNumbersOf: aKafkaRecordBatch at: aPlace ].
	code = 0 ifFalse: [
			^ answer
				  errorCode: code;
				  baseOffset: -1;
				  yourself ].
	log := self recordsOf: aPlace key at: aPlace value.
	self remember: aKafkaRecordBatch at: aPlace from: log size.
	answer baseOffset: log size.
	log addAll: aKafkaRecordBatch records.
	^ answer
]

{ #category : 'private' }
KafkaFakeLog >> checkNumbersOf: aKafkaRecordBatch at: aPlace [
	"The code of an error, or 0."

	| last |
	aKafkaRecordBatch producerId < 0 ifTrue: [ ^ 0 ].
	last := (states
		         at: {
				         aPlace.
				         aKafkaRecordBatch producerId }
		         ifAbsent: [ ^ 0 ]) last.
	aKafkaRecordBatch producerEpoch < last first ifTrue: [ ^ 47 ].
	aKafkaRecordBatch producerEpoch > last first ifTrue: [
			^ aKafkaRecordBatch baseSequence = 0
				  ifTrue: [ 0 ]
				  ifFalse: [ 45 ] ].
	^ aKafkaRecordBatch baseSequence = (last second + last third)
		  ifTrue: [ 0 ]
		  ifFalse: [ 45 ]
]

{ #category : 'initialization' }
KafkaFakeLog >> initialize [

	super initialize.
	guard := Semaphore forMutualExclusion.
	records := Dictionary new.
	states := Dictionary new.
	nextProducerId := 100.
	refusal := [ nil ].
	loss := [ false ]
]

{ #category : 'planting' }
KafkaFakeLog >> loseAnswer: aBlock [

	loss := aBlock
]

{ #category : 'private' }
KafkaFakeLog >> nameOf: aTopicProduceData [

	^ names detect: [ :each | each = aTopicProduceData name or: [ (broker idOf: each) = aTopicProduceData topicId ] ]
]

{ #category : 'private' }
KafkaFakeLog >> newProducer [

	| response |
	response := KafkaInitProducerIdResponse new.
	response
		producerId: nextProducerId;
		producerEpoch: 0.
	nextProducerId := nextProducerId + 1.
	^ response
]

{ #category : 'accessing' }
KafkaFakeLog >> numberOfProducers [

	^ nextProducerId - 100
]

{ #category : 'private' }
KafkaFakeLog >> offsetOf: aKafkaRecordBatch at: aPlace [
	"nil when the batch is not one of the last five of its producer."

	^ (states
		   at: {
				   aPlace.
				   aKafkaRecordBatch producerId }
		   ifAbsent: [ #(  ) ])
		  detect: [ :each | each first = aKafkaRecordBatch producerEpoch and: [ each second = aKafkaRecordBatch baseSequence ] ]
		  ifFound: [ :each | each fourth ]
		  ifNone: [ nil ]
]

{ #category : 'accessing' }
KafkaFakeLog >> recordsOf: aString at: index [

	^ records at: aString -> index ifAbsentPut: [ OrderedCollection new ]
]

{ #category : 'planting' }
KafkaFakeLog >> refuse: aBlock [

	refusal := aBlock
]

{ #category : 'private' }
KafkaFakeLog >> remember: aKafkaRecordBatch at: aPlace from: offset [
	"The last five. A batch without a number is not remembered."

	| state |
	aKafkaRecordBatch producerId < 0 ifTrue: [ ^ self ].
	state := states
		         at: {
				         aPlace.
				         aKafkaRecordBatch producerId }
		         ifAbsentPut: [ OrderedCollection new ].
	state add: {
			aKafkaRecordBatch producerEpoch.
			aKafkaRecordBatch baseSequence.
			aKafkaRecordBatch recordCount.
			offset }.
	state size > 5 ifTrue: [ state removeFirst ]
]

{ #category : 'initialization' }
KafkaFakeLog >> setBroker: aKafkaFakeBroker topics: topicNames partitions: count [

	broker := aKafkaFakeBroker.
	names := topicNames.
	broker
		leadTopics: topicNames partitions: count;
		on: KafkaInitProducerIdRequest
		do: [ self newProducer ];
		on: KafkaProduceRequest
		do: [ :request | guard critical: [ self write: request ] ]
]

{ #category : 'accessing' }
KafkaFakeLog >> valuesOf: aString at: index [

	^ guard critical: [ (self recordsOf: aString at: index) collect: [ :each | each valueString ] as: Array ]
]

{ #category : 'private' }
KafkaFakeLog >> write: aProduceRequest [

	| isLost response |
	isLost := false.
	response := KafkaProduceResponse new.
	response responses: (aProduceRequest topicData collect: [ :topic |
				 | name |
				 name := self nameOf: topic.
				 KafkaProduceResponseTopicProduce new
					 name: name;
					 topicId: topic topicId;
					 partitionResponses: (topic partitionData collect: [ :data |
									  | batch answer |
									  batch := (KafkaRecordBatch allIn: data records topic: name partition: data index) first.
									  answer := self answerTo: batch at: name -> data index.
									  (answer errorCode = 0 and: [ loss cull: batch ]) ifTrue: [ isLost := true ].
									  answer
										  index: data index;
										  yourself ]);
					 yourself ]).
	isLost ifTrue: [ broker dropConnections ].
	^ (isLost or: [ aProduceRequest acks = 0 ]) ifFalse: [ response ]
]
