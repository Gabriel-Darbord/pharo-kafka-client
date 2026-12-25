"
I am a topic, as a broker described it.

```
topic := administration topicNamed: 'greetings'.
topic partitions size.
topic lastRecords: 10
```

- id: a UUID. A topic that is deleted and made again with the same name has another one;
- isInternal: whether Apache Kafka keeps its own data in me;
- partitions: sorted by their number;
- administration: the KafkaAdministration that I come from, nil when I come from somebody else.
"
Class {
	#name : 'KafkaTopic',
	#superclass : 'Object',
	#instVars : [
		'name',
		'id',
		'isInternal',
		'partitions',
		'errorCode',
		'administration'
	],
	#category : 'Kafka-Metadata',
	#package : 'Kafka',
	#tag : 'Metadata'
}

{ #category : 'instance creation' }
KafkaTopic class >> from: aMetadataResponseTopic [

	^ self new readFrom: aMetadataResponseTopic
]

{ #category : 'accessing' }
KafkaTopic >> administration [

	^ administration
]

{ #category : 'initialization' }
KafkaTopic >> administration: aKafkaAdministration [

	administration := aKafkaAdministration
]

{ #category : 'accessing' }
KafkaTopic >> errorCode [
	"0 when there is none."

	^ errorCode
]

{ #category : 'accessing' }
KafkaTopic >> id [

	^ id
]

{ #category : 'testing' }
KafkaTopic >> isInternal [

	^ isInternal
]

{ #category : 'updating' }
KafkaTopic >> keepNewerPartitionsOf: aKafkaTopic [
	"A broker that is behind the others can still name an old leader. The epoch tells which one is newer."

	(id = aKafkaTopic id and: [ aKafkaTopic partitions size = partitions size ]) ifFalse: [ ^ self ].
	partitions := partitions with: aKafkaTopic partitions collect: [ :mine :other |
			              other leaderEpoch > mine leaderEpoch
				              ifTrue: [ other ]
				              ifFalse: [ mine ] ]
]

{ #category : 'reading' }
KafkaTopic >> lastRecords: count [
	"The newest ones, sorted by their time. Only for a topic that a KafkaAdministration gave."

	^ administration lastRecords: count of: name
]

{ #category : 'accessing' }
KafkaTopic >> name [

	^ name
]

{ #category : 'accessing' }
KafkaTopic >> partitionAt: index [
	"From 0. Signals an error when there is no such partition."

	^ partitions at: index + 1 ifAbsent: [
			  (KafkaServerError code: 3 text: ('The topic {1} has {2} partitions, and none with the number {3}' format: {
						    name.
						    partitions size.
						    index })) signal ]
]

{ #category : 'accessing' }
KafkaTopic >> partitions [

	^ partitions
]

{ #category : 'printing' }
KafkaTopic >> printOn: aStream [

	aStream
		nextPutAll: 'topic ';
		print: name;
		nextPutAll: ' with ';
		print: partitions size;
		nextPutAll: ' partitions'
]

{ #category : 'initialization' }
KafkaTopic >> readFrom: aMetadataResponseTopic [

	name := aMetadataResponseTopic name.
	id := aMetadataResponseTopic topicId.
	isInternal := aMetadataResponseTopic isInternal.
	errorCode := aMetadataResponseTopic errorCode.
	partitions := (aMetadataResponseTopic partitions collect: [ :each | KafkaPartition from: each ]) sorted: [ :one :other |
		              one index <= other index ]
]
