"
I list, create and delete the topics of a cluster, change their settings and the number of their partitions, and look at the groups of its consumers.

```
administration := KafkaAdministration on: 'localhost:9092'.
administration createTopic: 'greetings' partitions: 3.
administration topics.
administration growTopic: 'greetings' to: 5.
administration changeSettings: { 'retention.ms' -> 3600000 } asDictionary of: 'greetings'.
(administration groupNamed: 'readers') delay. ""how many records its members still have to read""
administration close
```

I keep nothing: each message asks the cluster. What a broker refuses is a KafkaServerError, with the name that Apache Kafka gives to it.
"
Class {
	#name : 'KafkaAdministration',
	#superclass : 'Object',
	#instVars : [
		'cluster'
	],
	#category : 'Kafka-Administration',
	#package : 'Kafka',
	#tag : 'Administration'
}

{ #category : 'instance creation' }
KafkaAdministration class >> on: aString [
	"The brokers, as in 'localhost:9092, localhost:9093'. Nothing is opened yet."

	^ self new
		  cluster: (KafkaCluster on: aString);
		  yourself
]

{ #category : 'topics' }
KafkaAdministration >> allTopics [

	^ (self metadataOf: nil) topics values sorted: #name ascending
]

{ #category : 'private - groups' }
KafkaAdministration >> askCoordinatorOf: groupName request: aKafkaRequest errorIn: aBlock [
	"The block takes the part with the error out of the answer. Tries again when the broker that looks after the group is another one now. Answers that part."

	| part |
	cluster retry: [
			cluster
				askCoordinatorOf: groupName
				type: 0
				request: aKafkaRequest
				errorCode: [ :answer |
						part := aBlock value: answer.
						part errorCode ] ].
	^ part
]

{ #category : 'cluster' }
KafkaAdministration >> brokers [
	"Those that work now."

	^ (self metadataOf: #(  )) brokers values sorted: #id ascending
]

{ #category : 'private - settings of topics' }
KafkaAdministration >> changeOf: aString to: anObject [
	"The operation 0 sets a value, and 1 takes it away."

	^ KafkaIncrementalAlterConfigsRequestAlterableConfig new
		  name: aString;
		  configOperation: (anObject ifNil: [ 1 ] ifNotNil: [ 0 ]);
		  value: (anObject ifNotNil: [ anObject asString ]);
		  yourself
]

{ #category : 'settings of topics' }
KafkaAdministration >> changeSettings: aDictionary of: aTopicName [
	"From the name of a setting to its value, as in { 'retention.ms' -> 3600000 } asDictionary. With nil, the topic has no value of its own any more. The other settings stay as they are. Either all are changed, or none. Signals INVALID_CONFIG when the brokers do not take one.
	For a moment, #settingsOf: can still give the old values."

	| result |
	result := (cluster askAnyBroker: (KafkaIncrementalAlterConfigsRequest new
			            resources: { (KafkaIncrementalAlterConfigsRequestAlterConfigsResource new
					             resourceType: self topicType;
					             resourceName: aTopicName;
					             configs: (aDictionary associations collect: [ :each | self changeOf: each key to: each value ]);
					             yourself) };
			            yourself)) responses first.
	KafkaServerError signalCode: result errorCode text: result errorMessage
]

{ #category : 'closing' }
KafkaAdministration >> close [

	cluster close
]

{ #category : 'initialization' }
KafkaAdministration >> cluster: aKafkaCluster [

	cluster := aKafkaCluster
]

{ #category : 'topics' }
KafkaAdministration >> createTopic: aString [
	"With as many partitions and copies as the brokers are set up to give."

	^ self createTopic: aString partitions: -1
]

{ #category : 'topics' }
KafkaAdministration >> createTopic: aString partitions: anInteger [

	^ self
		  createTopic: aString
		  partitions: anInteger
		  replicas: -1
		  settings: Dictionary new
]

{ #category : 'topics' }
KafkaAdministration >> createTopic: aString partitions: partitionCount replicas: replicaCount settings: aDictionary [
	"The settings are those of Apache Kafka for topics, as in { 'retention.ms' -> 3600000 } asDictionary. Answers the KafkaTopic, once it can be used. Signals TOPIC_ALREADY_EXISTS when there is one. That can also be mine: when a broker goes away before it answers, I ask another one."

	| topic result |
	topic := KafkaCreateTopicsRequestCreatableTopic new.
	topic
		name: aString;
		numPartitions: partitionCount;
		replicationFactor: replicaCount;
		configs: (aDictionary associations collect: [ :each |
						 KafkaCreateTopicsRequestCreatableTopicConfig new
							 name: each key;
							 value: each value asString;
							 yourself ]).
	result := (cluster askAnyBroker: (KafkaCreateTopicsRequest new
			            topics: { topic };
			            timeoutMs: self milliseconds;
			            yourself)) topics first.
	KafkaServerError signalCode: result errorCode text: result errorMessage.
	^ cluster retry: [ self readyTopicNamed: aString ]
]

{ #category : 'groups' }
KafkaAdministration >> deleteGroup: aString [
	"With the offsets that it has committed. Signals NON_EMPTY_GROUP while it has members."

	self
		askCoordinatorOf: aString
		request: (KafkaDeleteGroupsRequest new
				 groupsNames: { aString };
				 yourself)
		errorIn: [ :answer | answer results first ]
]

{ #category : 'topics' }
KafkaAdministration >> deleteTopic: aString [
	"With all its records."

	| result |
	result := (cluster askAnyBroker: (KafkaDeleteTopicsRequest new
			            topics: { (KafkaDeleteTopicsRequestDeleteTopicState new
					             name: aString;
					             yourself) };
			            topicNames: { aString };
			            timeoutMs: self milliseconds;
			            yourself)) responses first.
	KafkaServerError signalCode: result errorCode text: result errorMessage
]

{ #category : 'private - groups' }
KafkaAdministration >> describeClassicGroup: aString [

	^ self
		  askCoordinatorOf: aString
		  request: (KafkaDescribeGroupsRequest new
				   groups: { aString };
				   yourself)
		  errorIn: [ :answer | answer groups first ]
]

{ #category : 'private - groups' }
KafkaAdministration >> describeGroup: aString [
	"A group of the protocol of KIP-848."

	^ self
		  askCoordinatorOf: aString
		  request: (KafkaConsumerGroupDescribeRequest new
				   groupIds: { aString };
				   yourself)
		  errorIn: [ :answer | answer groups first ]
]

{ #category : 'private - topics' }
KafkaAdministration >> endOf: partitions [
	"From the partition to the offset that its next record gets."

	partitions do: [ :each | cluster addTopicNamed: each key ].
	cluster forgetMetadata.
	^ cluster retry: [ (KafkaOffsetFinder in: cluster) endOf: partitions ]
]

{ #category : 'groups' }
KafkaAdministration >> groupNamed: aString [
	"A KafkaGroup with its members. Signals GROUP_ID_NOT_FOUND when there is none, or when it is of a type that I do not know."

	^ (KafkaGroup in: self)
		  setName: aString;
		  readMembers;
		  yourself
]

{ #category : 'groups' }
KafkaAdministration >> groups [
	"Sorted by their name. Each broker knows those that it looks after."

	| found |
	found := OrderedCollection new.
	self brokers do: [ :broker | found addAll: (cluster retry: [ self groupsOf: broker ]) ].
	^ found sorted: #name ascending
]

{ #category : 'private - groups' }
KafkaAdministration >> groupsOf: aKafkaBroker [

	| answer |
	answer := cluster ask: KafkaListGroupsRequest new of: aKafkaBroker role: #shared.
	KafkaServerError signalCode: answer errorCode.
	^ answer groups collect: [ :each | (KafkaGroup in: self) readListed: each ]
]

{ #category : 'topics' }
KafkaAdministration >> growTopic: aString to: partitionCount [
	"Adds partitions until there are so many. They can not be taken away again. Answers the KafkaTopic, once the new ones can be used. Signals INVALID_PARTITIONS when there are as many already, or more.
	From then on, a key can belong to another partition than before."

	| result |
	result := (cluster askAnyBroker: (KafkaCreatePartitionsRequest new
			            topics: { (KafkaCreatePartitionsRequestTopic new
					             name: aString;
					             count: partitionCount;
					             assignments: nil;
					             yourself) };
			            timeoutMs: self milliseconds;
			            yourself)) results first.
	KafkaServerError signalCode: result errorCode text: result errorMessage.
	^ cluster retry: [ self readyTopicNamed: aString with: partitionCount ]
]

{ #category : 'topics' }
KafkaAdministration >> lastRecords: count of: aTopicName [
	"The newest ones, sorted by their time. No group moves on by that."

	| consumer records |
	self topicNamed: aTopicName.
	consumer := KafkaConsumer new
		            setCluster: (KafkaCluster withSettings: self settings) topics: { aTopicName };
		            yourself.
	records := [
		           consumer
			           seekToLast: count;
			           upToEnd ] ensure: [ consumer close ].
	^ (records sorted: #timestamp ascending , #partition ascending , #offset ascending) last: (count min: records size)
]

{ #category : 'private - topics' }
KafkaAdministration >> metadataOf: namesOrNil [
	"nil means all the topics."

	| answer metadata |
	answer := cluster retry: [
			          cluster askAnyBroker: (KafkaMetadataRequest new
					           allowAutoTopicCreation: false;
					           topics: (namesOrNil ifNotNil: [ :names |
									            names collect: [ :each |
												            KafkaMetadataRequestTopic new
													            name: each;
													            yourself ] ]);
					           yourself) ].
	KafkaServerError signalCode: answer errorCode.
	metadata := KafkaMetadata from: answer after: KafkaMetadata new.
	metadata topics do: [ :each | each administration: self ].
	^ metadata
]

{ #category : 'private' }
KafkaAdministration >> milliseconds [
	"How long a broker may work on a change of the topics. It answers before I give up."

	^ self settings requestTimeout asMilliSeconds * 9 // 10
]

{ #category : 'private - groups' }
KafkaAdministration >> offsetsOfGroup: aString [
	"From the partition to the committed offset. A topic that was deleted is left out."

	| part metadata offsets |
	part := self
		        askCoordinatorOf: aString
		        request: (KafkaOffsetFetchRequest new
				         groups: { (KafkaOffsetFetchRequestGroup new
						          groupId: aString;
						          topics: nil;
						          yourself) };
				         yourself)
		        errorIn: [ :answer | answer groups first ].
	metadata := self metadataOf: nil.
	offsets := Dictionary new.
	part topics do: [ :topic |
			(topic name ifEmpty: [ metadata nameOfTopic: topic topicId ifAbsent: [ nil ] ]) ifNotNil: [ :name |
					(metadata topics includesKey: name) ifTrue: [
							topic partitions do: [ :each |
								each committedOffset < 0 ifFalse: [ offsets at: name -> each partitionIndex put: each committedOffset ] ] ] ] ].
	^ offsets
]

{ #category : 'private - topics' }
KafkaAdministration >> readyTopicNamed: aString [
	"Signals an error that can be tried again while a partition has no leader."

	| topic |
	topic := self topicNamed: aString.
	topic partitions do: [ :each | KafkaServerError signalCode: each errorCode ].
	^ topic
]

{ #category : 'private - topics' }
KafkaAdministration >> readyTopicNamed: aString with: partitionCount [
	"As #readyTopicNamed:. A broker can be behind, and not know the new partitions yet."

	| topic |
	topic := self readyTopicNamed: aString.
	topic partitions size < partitionCount ifTrue: [ KafkaServerError signalCode: 5 ].
	^ topic
]

{ #category : 'accessing' }
KafkaAdministration >> settings [

	^ cluster settings
]

{ #category : 'settings of topics' }
KafkaAdministration >> settingsOf: aTopicName [
	"From the name of a setting to its KafkaTopicSetting, also for those that nobody has changed. Signals UNKNOWN_TOPIC_OR_PARTITION at once when there is no such topic."

	| result |
	result := (cluster askAnyBroker: (KafkaDescribeConfigsRequest new
			            resources: { (KafkaDescribeConfigsRequestResource new
					             resourceType: self topicType;
					             resourceName: aTopicName;
					             configurationKeys: nil;
					             yourself) };
			            includeDocumentation: true;
			            yourself)) results first.
	KafkaServerError signalCode: result errorCode text: result errorMessage.
	^ result configs collect: [ :each | each name -> (KafkaTopicSetting from: each) ] as: Dictionary
]

{ #category : 'topics' }
KafkaAdministration >> topicNamed: aString [
	"A KafkaTopic. Signals UNKNOWN_TOPIC_OR_PARTITION at once when there is none."

	| topic |
	topic := (self metadataOf: { aString }) topicNamed: aString.
	KafkaServerError signalCode: topic errorCode.
	^ topic
]

{ #category : 'private - settings of topics' }
KafkaAdministration >> topicType [
	"Brokers and groups have settings too. This is how a request says that it is about a topic."

	^ 2
]

{ #category : 'topics' }
KafkaAdministration >> topics [
	"Sorted by their name, without those that Apache Kafka keeps for itself. See #allTopics."

	^ self allTopics reject: [ :each | each isInternal ]
]
