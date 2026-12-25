"
I am the partitions of a consumer without a group: all those of its topics, or the ones that were chosen. Nobody else takes part, and the broker keeps no offsets for me.

- metadata: the one that I have looked at. New metadata can have more partitions;
- chosen: the numbers of the partitions to read, nil for all.
"
Class {
	#name : 'KafkaWholeTopics',
	#superclass : 'KafkaAssignment',
	#instVars : [
		'metadata',
		'chosen'
	],
	#category : 'Kafka-Consumer',
	#package : 'Kafka',
	#tag : 'Consumer'
}

{ #category : 'running' }
KafkaWholeTopics >> abandon [

	
]

{ #category : 'private' }
KafkaWholeTopics >> add: somePartitions [
	"A partition does not go away, so one that is missing is an accident of the metadata."

	| more |
	more := somePartitions reject: [ :each | partitions includes: each ].
	more ifNotEmpty: [ partitions := partitions , more ]
]

{ #category : 'accessing' }
KafkaWholeTopics >> chosen: indexesOrNil [

	chosen := indexesOrNil
]

{ #category : 'offsets' }
KafkaWholeTopics >> commitSoon: someKafkaConsumedOffsets [

	
]

{ #category : 'offsets' }
KafkaWholeTopics >> committedOffsetsOf: somePartitions [

	^ KafkaConsumedOffsets new
]

{ #category : 'offsets' }
KafkaWholeTopics >> hasCommitted: offset at: aPartition [
	"There is nothing to commit."

	^ true
]

{ #category : 'private' }
KafkaWholeTopics >> indexesOf: aTopicName [

	^ chosen ifNil: [
			  metadata topics
				  at: aTopicName
				  ifPresent: [ :topic | topic partitions collect: [ :each | each index ] as: Array ]
				  ifAbsent: [ #(  ) ] ]
]

{ #category : 'testing' }
KafkaWholeTopics >> keepsOffsets [

	^ false
]

{ #category : 'running' }
KafkaWholeTopics >> notePoll [

	| now |
	now := cluster knownMetadata.
	now == metadata ifTrue: [ ^ self ].
	metadata := now.
	self add: (topicNames asArray flatCollect: [ :name | (self indexesOf: name) collect: [ :index | name -> index ] ])
]

{ #category : 'running' }
KafkaWholeTopics >> start [
	"Signals an error when one of the topics is not there."

	topicNames do: [ :each |
			| topic |
			topic := cluster topicNamed: each.
			chosen ifNotNil: [ chosen do: [ :index | topic partitionAt: index ] ] ].
	self notePoll
]

{ #category : 'running' }
KafkaWholeTopics >> stop [

	
]
