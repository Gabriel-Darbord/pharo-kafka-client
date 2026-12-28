"
I am what a cluster said about itself at one moment: its brokers, and some of its topics. I never change. A KafkaCluster takes a new one of me when it learns more.

```
(KafkaCluster on: 'localhost:9092') metadata brokers
```

- brokers: from the id to the KafkaBroker;
- topics: from the name to the KafkaTopic;
- time: when I came, in milliseconds of the clock.
"
Class {
	#name : 'KafkaMetadata',
	#superclass : 'Object',
	#instVars : [
		'brokers',
		'topics',
		'clusterId',
		'controllerId',
		'time'
	],
	#category : 'Kafka-Metadata',
	#package : 'Kafka',
	#tag : 'Metadata'
}

{ #category : 'instance creation' }
KafkaMetadata class >> from: aKafkaMetadataResponse after: aKafkaMetadata [

	^ self new readFrom: aKafkaMetadataResponse after: aKafkaMetadata
]

{ #category : 'accessing' }
KafkaMetadata >> brokers [

	^ brokers
]

{ #category : 'accessing' }
KafkaMetadata >> clusterId [

	^ clusterId
]

{ #category : 'accessing' }
KafkaMetadata >> controllerId [

	^ controllerId
]

{ #category : 'initialization' }
KafkaMetadata >> initialize [

	super initialize.
	brokers := Dictionary new.
	topics := Dictionary new.
	time := 0
]

{ #category : 'testing' }
KafkaMetadata >> isOlderThan: aDuration [

	^ (Time millisecondsSince: time) > aDuration asMilliSeconds
]

{ #category : 'accessing' }
KafkaMetadata >> leaderEpochOf: index in: aTopicName [
	"nil when there is no leader now, or when I do not know it."

	| topic partition |
	topic := topics at: aTopicName ifAbsent: [ ^ nil ].
	partition := topic partitions at: index + 1 ifAbsent: [ ^ nil ].
	^ partition leader ifNotNil: [ partition leaderEpoch ]
]

{ #category : 'accessing' }
KafkaMetadata >> leaderOf: index in: aTopicName [
	"The KafkaBroker, or nil when it is not known."

	| topic |
	topic := topics at: aTopicName ifAbsent: [ ^ nil ].
	^ (topic partitions at: index + 1 ifAbsent: [ ^ nil ]) leader ifNotNil: [ :id | brokers at: id ifAbsent: [ nil ] ]
]

{ #category : 'accessing' }
KafkaMetadata >> nameOfTopic: aUUID ifAbsent: aBlock [

	^ topics detect: [ :each | each id = aUUID ] ifFound: [ :topic | topic name ] ifNone: aBlock
]

{ #category : 'initialization' }
KafkaMetadata >> readFrom: aKafkaMetadataResponse after: aKafkaMetadata [

	time := Time millisecondClockValue.
	clusterId := aKafkaMetadataResponse clusterId.
	controllerId := aKafkaMetadataResponse controllerId.
	brokers := aKafkaMetadataResponse brokers
		           collect: [ :each |
				           each nodeId -> (KafkaBroker
					            id: each nodeId
					            host: each host
					            port: each port
					            rack: each rack) ]
		           as: Dictionary.
	topics := aKafkaMetadataResponse topics collect: [ :each | each name -> (KafkaTopic from: each) ] as: Dictionary.
	topics do: [ :topic | aKafkaMetadata topics at: topic name ifPresent: [ :old | topic keepNewerPartitionsOf: old ] ]
]

{ #category : 'accessing' }
KafkaMetadata >> time [

	^ time
]

{ #category : 'accessing' }
KafkaMetadata >> topicNamed: aString [
	"Signals UNKNOWN_TOPIC_OR_PARTITION, which can be tried again."

	^ topics at: aString ifAbsent: [ KafkaServerError signalCode: 3 ]
]

{ #category : 'accessing' }
KafkaMetadata >> topics [

	^ topics
]
