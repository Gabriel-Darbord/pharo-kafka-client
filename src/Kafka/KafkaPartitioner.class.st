"
I choose the partition of a record.

```
KafkaPartitioner new partitionForKey: 'pharo' utf8Encoded in: 12
```

The same key always goes to the same partition, and it is the one that the Java client chooses: the hash murmur2 of the key, modulo the number of partitions. So programs in Java and in Pharo can write to the same topic.

A record without a key goes to any partition. I keep the same one until its batch is full, and then take another one by chance. This makes fewer and larger batches than a new choice for each record.

- choices: from the name of a topic to the partition for the records without a key.
"
Class {
	#name : 'KafkaPartitioner',
	#superclass : 'Object',
	#instVars : [
		'choices'
	],
	#category : 'Kafka-Producer',
	#package : 'Kafka',
	#tag : 'Producer'
}

{ #category : 'choosing' }
KafkaPartitioner >> forgetChoiceIn: aTopicName [
	"The next record without a key goes to a partition that is chosen again."

	choices removeKey: aTopicName ifAbsent: [ ]
]

{ #category : 'hashing' }
KafkaPartitioner >> hashOf: aByteArray [
	"Murmur2 with 32 bits, as in org.apache.kafka.common.utils.Utils."

	| hash size part rest |
	size := aByteArray size.
	hash := 16r9747B28C bitXor: size.
	1 to: size - 3 by: 4 do: [ :index |
			part := self scramble: (aByteArray uint32AtOffset: index - 1).
			part := self scramble: (part bitXor: (part bitShift: -24)).
			hash := (self scramble: hash) bitXor: part ].
	rest := size bitAnd: 3.
	rest = 0 ifFalse: [
			rest = 3 ifTrue: [ hash := hash bitXor: ((aByteArray at: size) bitShift: 16) ].
			rest > 1 ifTrue: [ hash := hash bitXor: ((aByteArray at: size - rest + 2) bitShift: 8) ].
			hash := self scramble: (hash bitXor: (aByteArray at: size - rest + 1)) ].
	hash := self scramble: (hash bitXor: (hash bitShift: -13)).
	^ hash bitXor: (hash bitShift: -15)
]

{ #category : 'initialization' }
KafkaPartitioner >> initialize [

	super initialize.
	choices := Dictionary new
]

{ #category : 'choosing' }
KafkaPartitioner >> partitionForKey: aByteArray in: count [

	^ ((self hashOf: aByteArray) bitAnd: 16r7FFFFFFF) \\ count
]

{ #category : 'choosing' }
KafkaPartitioner >> partitionWithoutKeyIn: aTopicName from: count [

	^ (choices at: aTopicName ifAbsentPut: [ SharedRandom globalGenerator nextInteger: count ]) - 1
]

{ #category : 'hashing' }
KafkaPartitioner >> scramble: anInteger [
	"Times the constant of murmur2, modulo 2 to the power of 32. In two halves, so that no large integer is made."

	^ (((anInteger bitShift: -16) * 16r5BD1E995 bitAnd: 16rFFFF) bitShift: 16) + ((anInteger bitAnd: 16rFFFF) * 16r5BD1E995) bitAnd:
		  16rFFFFFFFF
]
