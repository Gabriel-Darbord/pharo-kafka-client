"
I check the choice of a partition. The hashes come from the test UtilsTest of the Java client. The check `partitions` in checks/java compares many random keys.
"
Class {
	#name : 'KafkaPartitionerTest',
	#superclass : 'TestCase',
	#instVars : [
		'partitioner'
	],
	#category : 'Kafka-Tests-Producer',
	#package : 'Kafka-Tests',
	#tag : 'Producer'
}

{ #category : 'running' }
KafkaPartitionerTest >> setUp [

	super setUp.
	partitioner := KafkaPartitioner new
]

{ #category : 'tests' }
KafkaPartitionerTest >> testHash [

	{
		('21' -> -973932308).
		('foobar' -> -790332482).
		('a-little-bit-long-string' -> -985981536).
		('a-little-bit-longer-string' -> -1486304829).
		('lkjh234lh9fiuh90y23oiuhsafujhadof229phr9h19h89h8' -> -58897971).
		('abc' -> 479470107) } do: [ :each |
		self assert: (partitioner hashOf: each key utf8Encoded) equals: (each value bitAnd: 16rFFFFFFFF) ]
]

{ #category : 'tests' }
KafkaPartitionerTest >> testHashOfNothing [
	"An empty key is a key."

	self assert: ((partitioner partitionForKey: #[  ] in: 12) between: 0 and: 11)
]

{ #category : 'tests' }
KafkaPartitionerTest >> testPartitionIsNeverNegative [

	{ '21'. 'foobar'. 'abc' } do: [ :each | self assert: ((partitioner partitionForKey: each utf8Encoded in: 7) between: 0 and: 6) ]
]

{ #category : 'tests' }
KafkaPartitionerTest >> testSameAsTheJavaClient [

	| exchange |
	exchange := KafkaPartitionExchange new.
	exchange check: (KafkaRepository fileAt: #( 'checks' 'samples' 'partitions.jsonl' )).
	self assertEmpty: exchange problems.
	self assert: exchange lines equals: 200
]

{ #category : 'tests' }
KafkaPartitionerTest >> testWithoutKeyStaysUntilTheBatchIsFull [

	| first seen |
	first := partitioner partitionWithoutKeyIn: 'a' from: 50.
	20 timesRepeat: [ self assert: (partitioner partitionWithoutKeyIn: 'a' from: 50) equals: first ].
	seen := Set new.
	100 timesRepeat: [
			partitioner forgetChoiceIn: 'a'.
			seen add: (partitioner partitionWithoutKeyIn: 'a' from: 50) ].
	self assert: seen size > 10.
	seen do: [ :each | self assert: (each between: 0 and: 49) ]
]
