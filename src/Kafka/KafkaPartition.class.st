"
I am one partition of a topic, as a broker described it.

```
((administration topicNamed: 'greetings') partitions at: 1) leader
```

- index: my number, from 0;
- leader: the id of the broker that takes and gives my records, nil when there is none now;
- leaderEpoch: how many times the leader changed;
- replicas, inSyncReplicas: the ids of the brokers with a copy, and of those whose copy is complete.
"
Class {
	#name : 'KafkaPartition',
	#superclass : 'Object',
	#instVars : [
		'index',
		'leader',
		'leaderEpoch',
		'replicas',
		'inSyncReplicas',
		'errorCode'
	],
	#category : 'Kafka-Metadata',
	#package : 'Kafka',
	#tag : 'Metadata'
}

{ #category : 'instance creation' }
KafkaPartition class >> from: aMetadataResponsePartition [

	^ self new readFrom: aMetadataResponsePartition
]

{ #category : 'accessing' }
KafkaPartition >> errorCode [
	"0 when there is none."

	^ errorCode
]

{ #category : 'accessing' }
KafkaPartition >> inSyncReplicas [

	^ inSyncReplicas
]

{ #category : 'accessing' }
KafkaPartition >> index [

	^ index
]

{ #category : 'accessing' }
KafkaPartition >> leader [

	^ leader
]

{ #category : 'accessing' }
KafkaPartition >> leaderEpoch [

	^ leaderEpoch
]

{ #category : 'printing' }
KafkaPartition >> printOn: aStream [

	aStream
		nextPutAll: 'partition ';
		print: index.
	leader ifNil: [ aStream nextPutAll: ' without a leader' ] ifNotNil: [
			aStream
				nextPutAll: ' led by broker ';
				print: leader ]
]

{ #category : 'initialization' }
KafkaPartition >> readFrom: aMetadataResponsePartition [

	index := aMetadataResponsePartition partitionIndex.
	leader := aMetadataResponsePartition leaderId.
	leader < 0 ifTrue: [ leader := nil ].
	leaderEpoch := aMetadataResponsePartition leaderEpoch.
	replicas := aMetadataResponsePartition replicaNodes.
	inSyncReplicas := aMetadataResponsePartition isrNodes.
	errorCode := aMetadataResponsePartition errorCode
]

{ #category : 'accessing' }
KafkaPartition >> replicas [

	^ replicas
]
