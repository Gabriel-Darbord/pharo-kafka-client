"
I compare the partitions that Pharo chooses for random keys with those of the Java client. The program partitions-make of checks/java writes the file.

```
exchange := KafkaPartitionExchange new.
exchange check: '/tmp/partitions.jsonl' asFileReference.
exchange problems
```
"
Class {
	#name : 'KafkaPartitionExchange',
	#superclass : 'Object',
	#instVars : [
		'partitioner',
		'problems',
		'lines'
	],
	#category : 'Kafka-Checks-Records',
	#package : 'Kafka-Checks',
	#tag : 'Records'
}

{ #category : 'checking' }
KafkaPartitionExchange >> check: aFileReference [

	aFileReference readStreamDo: [ :stream |
			[ stream atEnd ] whileFalse: [
					| line chosen |
					line := STONJSON fromString: stream nextLine.
					lines := lines + 1.
					chosen := partitioner partitionForKey: (line at: 'key') base64Decoded asByteArray in: (line at: 'partitions').
					chosen = (line at: 'partition') ifFalse: [ problems add: line ] ] ]
]

{ #category : 'initialization' }
KafkaPartitionExchange >> initialize [

	super initialize.
	partitioner := KafkaPartitioner new.
	problems := OrderedCollection new.
	lines := 0
]

{ #category : 'accessing' }
KafkaPartitionExchange >> lines [
	"How many lines I have checked."

	^ lines
]

{ #category : 'accessing' }
KafkaPartitionExchange >> partitioner: aKafkaPartitioner [

	partitioner := aKafkaPartitioner
]

{ #category : 'accessing' }
KafkaPartitionExchange >> problems [
	"The lines with another partition."

	^ problems
]
