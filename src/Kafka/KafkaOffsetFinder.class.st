"
I ask the leaders of partitions for offsets: the first one, the one after the last, or the first one since a time.

```
(KafkaOffsetFinder in: cluster) endOf: { 'greetings' -> 0 }
```

A partition is an association from the name of its topic to its number. I answer a dictionary from the partition to the offset. I try once, and signal an error when one of the leaders does not answer.

I also ask where the records of a leader of before end in the log of now, see #endsOf:.

- isolationLevel: 1 when only committed records count. Then the end is before the first transaction that is still open;
- leaderEpochs: from a partition to the leader that wrote the record at the offset that I found last.
"
Class {
	#name : 'KafkaOffsetFinder',
	#superclass : 'Object',
	#instVars : [
		'cluster',
		'isolationLevel',
		'leaderEpochs'
	],
	#category : 'Kafka-Metadata',
	#package : 'Kafka',
	#tag : 'Metadata'
}

{ #category : 'instance creation' }
KafkaOffsetFinder class >> in: aKafkaCluster [

	^ self new
		  setCluster: aKafkaCluster;
		  yourself
]

{ #category : 'private' }
KafkaOffsetFinder >> ask: partitions requests: aBlock do: anotherBlock [
	"The first block makes the request for those that have the same leader, and the second one gets the answer."

	((partitions collect: [ :each | (cluster leaderOf: each value in: each key) -> each ] as: OrderedCollection) groupedBy: [ :each |
		 each key ]) keysAndValuesDo: [ :leader :pairs |
		anotherBlock value: (cluster ask: (aBlock value: (pairs collect: [ :each | each value ])) of: leader role: #shared) ]
]

{ #category : 'finding' }
KafkaOffsetFinder >> beginningOf: partitions [

	^ self offsetsOf: partitions at: -2
]

{ #category : 'private' }
KafkaOffsetFinder >> checkErrorOf: anAnswerForOnePartition [

	| error |
	anAnswerForOnePartition errorCode = 0 ifTrue: [ ^ self ].
	error := KafkaServerError code: anAnswerForOnePartition errorCode.
	error isMetadataStale ifTrue: [ cluster forgetMetadata ].
	error signal
]

{ #category : 'finding' }
KafkaOffsetFinder >> endOf: partitions [

	^ self offsetsOf: partitions at: -1
]

{ #category : 'finding' }
KafkaOffsetFinder >> endsOf: epochs [
	"Where the records of a leader of before end in the log of the leader of now. From a partition to an association, from the epoch of the leader of now to the epoch of the other one. Answers a dictionary from the partition to the KafkaOffsetForLeaderEpochResponseEpochEndOffset. In it, the epoch is the last one in the log that is not newer than that of the other leader, and the offset is where its records end. Both are -1 when the leader does not know."

	| found |
	found := Dictionary new.
	self ask: epochs keys requests: [ :partitions | self epochRequestFor: partitions from: epochs ] do: [ :answer |
			answer topics do: [ :topic |
					topic partitions do: [ :each |
							self checkErrorOf: each.
							found at: topic topic -> each partition put: each ] ] ].
	^ found
]

{ #category : 'private' }
KafkaOffsetFinder >> epochRequestFor: partitions from: epochs [

	^ KafkaOffsetForLeaderEpochRequest new
		  replicaId: -1;
		  topics: ((partitions groupedBy: [ :each | each key ]) associations collect: [ :topic |
						   KafkaOffsetForLeaderEpochRequestOffsetForLeaderTopic new
							   topic: topic key;
							   partitions: (topic value collect: [ :each |
											    KafkaOffsetForLeaderEpochRequestOffsetForLeaderPartition new
												    partition: each value;
												    currentLeaderEpoch: (epochs at: each) key;
												    leaderEpoch: (epochs at: each) value;
												    yourself ]);
							   yourself ]);
		  yourself
]

{ #category : 'initialization' }
KafkaOffsetFinder >> initialize [

	super initialize.
	isolationLevel := 0.
	leaderEpochs := Dictionary new
]

{ #category : 'accessing' }
KafkaOffsetFinder >> isolationLevel: anInteger [

	isolationLevel := anInteger
]

{ #category : 'finding' }
KafkaOffsetFinder >> leaderEpochOf: aPartition [
	"Of the record at the offset that I found last for it. -1 when the broker did not say it."

	^ leaderEpochs at: aPartition ifAbsent: [ -1 ]
]

{ #category : 'finding' }
KafkaOffsetFinder >> offsetsOf: partitions at: timestamp [

	| found |
	found := Dictionary new.
	self ask: partitions requests: [ :some | self requestFor: some at: timestamp ] do: [ :answer | self take: answer in: found ].
	^ found
]

{ #category : 'finding' }
KafkaOffsetFinder >> offsetsOf: partitions since: aDateAndTime [
	"The end where there is no record as new as that."

	| found missing |
	found := self offsetsOf: partitions at: (aDateAndTime - DateAndTime unixEpoch) asMilliSeconds.
	missing := partitions select: [ :each | (found at: each) < 0 ].
	missing ifNotEmpty: [ found addAll: (self endOf: missing) ].
	^ found
]

{ #category : 'private' }
KafkaOffsetFinder >> requestFor: partitions at: timestamp [

	| request |
	request := KafkaListOffsetsRequest new.
	^ request
		  replicaId: -1;
		  isolationLevel: isolationLevel;
		  timeoutMs: cluster settings requestTimeout asMilliSeconds;
		  topics: ((partitions groupedBy: [ :each | each key ]) associations collect: [ :topic |
						   KafkaListOffsetsRequestTopic new
							   name: topic key;
							   partitions: (topic value collect: [ :each |
											    KafkaListOffsetsRequestPartition new
												    partitionIndex: each value;
												    timestamp: timestamp;
												    yourself ]);
							   yourself ]);
		  yourself
]

{ #category : 'initialization' }
KafkaOffsetFinder >> setCluster: aKafkaCluster [

	cluster := aKafkaCluster
]

{ #category : 'private' }
KafkaOffsetFinder >> take: aResponse in: aDictionary [
	"The first error is signaled, and the metadata is asked again when it says so."

	aResponse topics do: [ :topic |
			topic partitions do: [ :each |
					| partition |
					self checkErrorOf: each.
					partition := topic name -> each partitionIndex.
					aDictionary at: partition put: each offset.
					leaderEpochs at: partition put: each leaderEpoch ] ]
]
