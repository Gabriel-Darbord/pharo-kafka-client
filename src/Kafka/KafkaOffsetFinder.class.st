"
I ask the leaders of partitions for offsets: the first one, the one after the last, or the first one since a time.

```
(KafkaOffsetFinder in: cluster) endOf: { 'greetings' -> 0 }
```

A partition is an association from the name of its topic to its number. I answer a dictionary from the partition to the offset. I try once, and signal an error when one of the leaders does not answer.

- isolationLevel: 1 when only committed records count. Then the end is before the first transaction that is still open.
"
Class {
	#name : 'KafkaOffsetFinder',
	#superclass : 'Object',
	#instVars : [
		'cluster',
		'isolationLevel'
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

{ #category : 'finding' }
KafkaOffsetFinder >> beginningOf: partitions [

	^ self offsetsOf: partitions at: -2
]

{ #category : 'finding' }
KafkaOffsetFinder >> endOf: partitions [

	^ self offsetsOf: partitions at: -1
]

{ #category : 'initialization' }
KafkaOffsetFinder >> initialize [

	super initialize.
	isolationLevel := 0
]

{ #category : 'accessing' }
KafkaOffsetFinder >> isolationLevel: anInteger [

	isolationLevel := anInteger
]

{ #category : 'private' }
KafkaOffsetFinder >> offsetsOf: partitions at: timestamp [

	| found |
	found := Dictionary new.
	((partitions collect: [ :each | (cluster leaderOf: each value in: each key) -> each ] as: OrderedCollection) groupedBy: [ :each |
		 each key ]) keysAndValuesDo: [ :leader :pairs |
			self
				take: (cluster ask: (self requestFor: (pairs collect: [ :each | each value ]) at: timestamp) of: leader role: #shared)
				in: found ].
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
					| error |
					each errorCode = 0 ifFalse: [
							error := KafkaServerError code: each errorCode.
							error isMetadataStale ifTrue: [ cluster forgetMetadata ].
							error signal ].
					aDictionary at: topic name -> each partitionIndex put: each offset ] ]
]
