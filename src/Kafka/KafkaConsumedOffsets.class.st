"
I am how far a consumer has read its partitions, ready to be committed for its group.

- places: from a partition, as an association from the name of its topic to its number, to an association from the offset of the next record to the epoch of the leader that wrote the last one.
"
Class {
	#name : 'KafkaConsumedOffsets',
	#superclass : 'Object',
	#instVars : [
		'places'
	],
	#category : 'Kafka-Consumer',
	#package : 'Kafka',
	#tag : 'Consumer'
}

{ #category : 'accessing' }
KafkaConsumedOffsets class >> firstErrorIn: aCommitResponse [
	"The first code that is not 0, in the answer to a commit with or without a transaction."

	^ self firstErrorIn: aCommitResponse except: #(  )
]

{ #category : 'accessing' }
KafkaConsumedOffsets class >> firstErrorIn: aCommitResponse except: codes [
	"0 when there is no other one than these."

	aCommitResponse topics do: [ :topic |
		topic partitions do: [ :each | (each errorCode = 0 or: [ codes includes: each errorCode ]) ifFalse: [ ^ each errorCode ] ] ].
	^ 0
]

{ #category : 'adding' }
KafkaConsumedOffsets >> addAll: aKafkaConsumedOffsets [

	places addAll: aKafkaConsumedOffsets places
]

{ #category : 'adding' }
KafkaConsumedOffsets >> at: aPartition put: offset leaderEpoch: epoch [

	places at: aPartition put: offset -> epoch
]

{ #category : 'initialization' }
KafkaConsumedOffsets >> initialize [

	super initialize.
	places := Dictionary new
]

{ #category : 'testing' }
KafkaConsumedOffsets >> isEmpty [

	^ places isEmpty
]

{ #category : 'accessing' }
KafkaConsumedOffsets >> leaderEpochAt: aPartition [
	"-1 when I do not know it."

	^ places at: aPartition ifPresent: [ :each | each value ] ifAbsent: [ -1 ]
]

{ #category : 'accessing' }
KafkaConsumedOffsets >> offsetAt: aPartition [
	"nil when I do not know it."

	^ places at: aPartition ifPresent: [ :each | each key ] ifAbsent: [ nil ]
]

{ #category : 'converting' }
KafkaConsumedOffsets >> onlyTopicsIn: aKafkaMetadata [

	| known |
	known := self class new.
	places keysAndValuesDo: [ :partition :place |
		(aKafkaMetadata topics includesKey: partition key) ifTrue: [ known at: partition put: place key leaderEpoch: place value ] ].
	^ known
]

{ #category : 'accessing' }
KafkaConsumedOffsets >> places [

	^ places
]

{ #category : 'printing' }
KafkaConsumedOffsets >> printOn: aStream [

	super printOn: aStream.
	aStream nextPut: $(.
	places associations
		do: [ :each |
				aStream
					nextPutAll: each key key;
					nextPut: $-;
					print: each key value;
					nextPutAll: ': ';
					print: each value key ]
		separatedBy: [ aStream nextPutAll: ', ' ].
	aStream nextPut: $)
]

{ #category : 'converting' }
KafkaConsumedOffsets >> topicsAs: aTopicClass partitionsAs: aPartitionClass in: aKafkaMetadata [
	"For a request to commit. New versions of it name a topic by its id, old ones by its name."

	^ (places associations groupedBy: [ :each | each key key ]) associations collect: [ :topic |
			  aTopicClass new
				  name: topic key;
				  topicId: (aKafkaMetadata topicNamed: topic key) id;
				  partitions: (topic value collect: [ :each |
								   aPartitionClass new
									   partitionIndex: each key value;
									   committedOffset: each value key;
									   committedLeaderEpoch: each value value;
									   committedMetadata: '';
									   yourself ]);
				  yourself ]
]
