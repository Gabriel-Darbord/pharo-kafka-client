"
I say which partitions a consumer reads. My subclasses are KafkaGroupMember, which shares them with the other members of a group, and KafkaWholeTopics, which takes all.

A partition is here an association from the name of its topic to its number.

- topicNames: the topics that the user wants to read;
- news: signaled when there is something for the consumer;
- partitions: an array, another object each time that it changes. The consumer compares only the identity.
"
Class {
	#name : 'KafkaAssignment',
	#superclass : 'Object',
	#instVars : [
		'cluster',
		'topicNames',
		'news',
		'partitions'
	],
	#category : 'Kafka-Consumer',
	#package : 'Kafka',
	#tag : 'Consumer'
}

{ #category : 'instance creation' }
KafkaAssignment class >> in: aKafkaCluster topics: names news: aSemaphore [

	^ self new
		  setCluster: aKafkaCluster topics: names news: aSemaphore;
		  yourself
]

{ #category : 'running' }
KafkaAssignment >> abandon [
	"Ends without a word to the brokers."

	self subclassResponsibility
]

{ #category : 'offsets' }
KafkaAssignment >> commit: someKafkaConsumedOffsets [
	"Waits for the confirmation. Only when I keep offsets."

	self shouldNotImplement
]

{ #category : 'committing' }
KafkaAssignment >> commit: someKafkaConsumedOffsets through: aKafkaSender [
	"In a transaction. Only when I keep offsets."

	self shouldNotImplement
]

{ #category : 'offsets' }
KafkaAssignment >> commitLast: someKafkaConsumedOffsets [
	"Before partitions go away. Waits for the confirmation, but not for a topic that was deleted. Only when I keep offsets."

	self shouldNotImplement
]

{ #category : 'offsets' }
KafkaAssignment >> commitSoon: someKafkaConsumedOffsets [
	"Does not wait."

	self subclassResponsibility
]

{ #category : 'offsets' }
KafkaAssignment >> committedOffsetsOf: somePartitions [
	"KafkaConsumedOffsets, only with those that are known."

	self subclassResponsibility
]

{ #category : 'offsets' }
KafkaAssignment >> hasCommitted: offset at: aPartition [

	self subclassResponsibility
]

{ #category : 'accessing' }
KafkaAssignment >> incarnation [
	"Another number when all the partitions were lost at once."

	^ 0
]

{ #category : 'initialization' }
KafkaAssignment >> initialize [

	super initialize.
	partitions := #(  )
]

{ #category : 'testing' }
KafkaAssignment >> keepsOffsets [
	"Whether the broker keeps the place of the consumer."

	self subclassResponsibility
]

{ #category : 'accessing' }
KafkaAssignment >> leavesForGood: aBoolean [
	"Only a lasting member of a group can come back."

	
]

{ #category : 'running' }
KafkaAssignment >> notePoll [
	"The user asks for records. Must be fast. Signals the error when I can not go on."

	self subclassResponsibility
]

{ #category : 'offsets' }
KafkaAssignment >> owns: somePartitions incarnation: anInteger [
	"The consumer reads these partitions now, and no other ones."

	
]

{ #category : 'accessing' }
KafkaAssignment >> partitions [

	^ partitions
]

{ #category : 'initialization' }
KafkaAssignment >> setCluster: aKafkaCluster topics: names news: aSemaphore [

	cluster := aKafkaCluster.
	topicNames := names.
	news := aSemaphore
]

{ #category : 'running' }
KafkaAssignment >> start [

	self subclassResponsibility
]

{ #category : 'running' }
KafkaAssignment >> stop [

	self subclassResponsibility
]
