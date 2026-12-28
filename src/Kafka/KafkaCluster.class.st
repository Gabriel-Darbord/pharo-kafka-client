"
I am the brokers together, for one client. I know which of them leads a partition or looks after a group, I keep the connections, and I ask again when something went wrong.

```
cluster := KafkaCluster on: 'localhost:9092'.
cluster topicNamed: 'greetings'.
cluster leaderOf: 0 in: 'greetings'.
cluster close
```

When an error can be tried again, #retry: does so, with a longer wait each time. It asks for new metadata first when the error says that mine are old.

A broker handles the requests of one connection one after the other. So I keep several connections to one broker, by their role: a consumer that waits for records must not hold back its own sign of life.

- connections: from a broker and a role to the KafkaPromise of a connection;
- metadata: what I last heard, isStale when an error said that it is old;
- topicNames: the topics that somebody asked for. New metadata covers all of them;
- mayCreateTopics: whether the broker may create a topic that I ask for;
- coordinators: from the type and the name of a group or a transaction to its broker.
"
Class {
	#name : 'KafkaCluster',
	#superclass : 'Object',
	#instVars : [
		'settings',
		'guard',
		'refreshing',
		'connections',
		'metadata',
		'topicNames',
		'mayCreateTopics',
		'coordinators',
		'isClosed',
		'isStale'
	],
	#category : 'Kafka-Connections',
	#package : 'Kafka',
	#tag : 'Connections'
}

{ #category : 'instance creation' }
KafkaCluster class >> on: aString [
	"The brokers, as in 'localhost:9092, localhost:9093'. Nothing is opened yet."

	| cluster |
	cluster := self new.
	cluster settings brokers: aString.
	^ cluster
]

{ #category : 'instance creation' }
KafkaCluster class >> withSettings: aKafkaSettings [
	"With connections of its own."

	^ self new
		  settings: aKafkaSettings;
		  yourself
]

{ #category : 'metadata' }
KafkaCluster >> addTopicNamed: aString [

	guard critical: [ topicNames add: aString ]
]

{ #category : 'metadata' }
KafkaCluster >> addTopicsWithIds: someUUIDs [
	"Asks for their names. An answer has either names or ids, so the metadata come with a second question. A topic that was deleted meanwhile is left out."

	| request answer |
	request := KafkaMetadataRequest new.
	request
		allowAutoTopicCreation: false;
		topics: (someUUIDs collect: [ :each |
						 KafkaMetadataRequestTopic new
							 topicId: each;
							 name: nil;
							 yourself ]).
	answer := self askAnyBroker: request.
	KafkaServerError signalCode: answer errorCode.
	answer topics do: [ :each | each errorCode = 0 ifTrue: [ self addTopicNamed: each name ] ].
	self refreshMetadata
]

{ #category : 'requests' }
KafkaCluster >> ask: aKafkaRequest of: aKafkaBroker role: aSymbol [
	"Waits for the answer."

	^ (self connectionTo: aKafkaBroker role: aSymbol) ask: aKafkaRequest
]

{ #category : 'requests' }
KafkaCluster >> askAnyBroker: aKafkaRequest [
	"One after the other, until one answers."

	| last |
	self brokersToTry do: [ :each |
			[ ^ self ask: aKafkaRequest of: each role: #shared ]
				on: KafkaError
				do: [ :error |
						error isRetriable ifFalse: [ error pass ].
						last := error ] ].
	last copy signal
]

{ #category : 'coordinators' }
KafkaCluster >> askCoordinatorOf: aString type: anInteger request: aKafkaRequest errorCode: aBlock [
	"The block takes the error code out of the answer. Tries once, and asks for the coordinator again the next time when it was not the right one."

	^ [
		  | answer |
		  answer := self ask: aKafkaRequest of: (self coordinatorOf: aString type: anInteger) role: #coordinator.
		  KafkaServerError signalCode: (aBlock value: answer).
		  answer ]
		  on: KafkaError
		  do: [ :error |
				  (self isAboutCoordinator: error) ifTrue: [ self forgetCoordinatorOf: aString type: anInteger ].
				  error pass ]
]

{ #category : 'metadata' }
KafkaCluster >> brokerNumbered: anIntegerOrNil [

	^ metadata brokers at: anIntegerOrNil ifAbsent: [ (KafkaServerError code: 5 text: 'The partition has no leader now') signal ]
]

{ #category : 'private' }
KafkaCluster >> brokersToTry [
	"First those with a connection, then the others that I know, then those that the user named."

	| known connected |
	known := metadata brokers values shuffled.
	connected := guard critical: [
			             known select: [ :each |
					             self isUsable: (connections
							              at: {
									              each.
									              #shared }
							              ifAbsent: [ nil ]) ] ].
	^ connected , (known copyWithoutAll: connected) , settings brokers
]

{ #category : 'closing' }
KafkaCluster >> close [

	| all |
	guard critical: [
			isClosed := true.
			all := connections values.
			connections := Dictionary new ].
	all do: [ :each | each whenDone: [ :promise | promise value ifNotNil: [ :connection | connection close ] ] ]
]

{ #category : 'private' }
KafkaCluster >> closeFirstConnections [
	"The brokers now have a number, and their connections are made again under it."

	| old |
	metadata brokers ifEmpty: [ ^ self ].
	guard critical: [
			old := connections associations select: [ :each | each key first id isNil and: [ each value isDone ] ].
			old do: [ :each | connections removeKey: each key ] ].
	old do: [ :each | each value value ifNotNil: [ :connection | connection closeWhenIdle ] ]
]

{ #category : 'private' }
KafkaCluster >> closedError [

	^ KafkaClosed new messageText: 'This client was closed'
]

{ #category : 'connections' }
KafkaCluster >> connectionTo: aKafkaBroker role: aSymbol [

	^ (self promiseOfConnectionTo: aKafkaBroker role: aSymbol) wait
]

{ #category : 'coordinators' }
KafkaCluster >> coordinatorOf: aString type: anInteger [
	"The type is 0 for a group and 1 for a transaction. Tries once."

	| key request found |
	key := anInteger -> aString.
	(guard critical: [ coordinators at: key ifAbsent: [ nil ] ]) ifNotNil: [ :broker | ^ broker ].
	request := KafkaFindCoordinatorRequest new.
	request
		keyType: anInteger;
		coordinatorKeys: { aString }.
	found := (self askAnyBroker: request) coordinators first.
	KafkaServerError signalCode: found errorCode text: found errorMessage.
	^ guard critical: [ coordinators at: key put: (KafkaBroker id: found nodeId host: found host port: found port) ]
]

{ #category : 'coordinators' }
KafkaCluster >> forgetCoordinatorOf: aString type: anInteger [

	guard critical: [ coordinators removeKey: anInteger -> aString ifAbsent: [ ] ]
]

{ #category : 'metadata' }
KafkaCluster >> forgetMetadata [
	"Something was not where I thought. The next one who needs it asks again."

	isStale := true
]

{ #category : 'initialization' }
KafkaCluster >> initialize [

	super initialize.
	settings := KafkaSettings new.
	guard := Semaphore forMutualExclusion.
	refreshing := Semaphore forMutualExclusion.
	connections := Dictionary new.
	metadata := KafkaMetadata new.
	isStale := true.
	topicNames := Set new.
	mayCreateTopics := false.
	coordinators := Dictionary new.
	isClosed := false
]

{ #category : 'private' }
KafkaCluster >> isAboutCoordinator: aKafkaError [
	"COORDINATOR_NOT_AVAILABLE and NOT_COORDINATOR, or no answer at all."

	^ aKafkaError isMetadataStale or: [ aKafkaError class = KafkaServerError and: [ #( 15 16 ) includes: aKafkaError code ] ]
]

{ #category : 'testing' }
KafkaCluster >> isClosed [

	^ isClosed
]

{ #category : 'metadata' }
KafkaCluster >> isMetadataStale [

	^ isStale or: [ metadata isOlderThan: settings metadataAge ]
]

{ #category : 'private' }
KafkaCluster >> isUsable: aPromiseOrNil [

	aPromiseOrNil ifNil: [ ^ false ].
	^ aPromiseOrNil isDone not or: [ aPromiseOrNil isFailed not and: [ aPromiseOrNil value isUsable ] ]
]

{ #category : 'metadata' }
KafkaCluster >> keepTopicsNamed: names [
	"New metadata do not cover the others any more."

	guard critical: [ topicNames := names asSet ]
]

{ #category : 'metadata' }
KafkaCluster >> knownMetadata [
	"What I know now, also when it is old. Never waits."

	^ metadata
]

{ #category : 'metadata' }
KafkaCluster >> knownTopicNamed: aString [
	"Tries once, and signals an error when the topic is not known."

	| topic |
	self addTopicNamed: aString.
	topic := self metadata topics at: aString ifAbsent: [
			         self refreshMetadata.
			         metadata topics at: aString ifAbsent: [ ^ (KafkaServerError code: 3) signal ] ].
	KafkaServerError signalCode: topic errorCode text: ('The topic {1}: {2}' format: {
				 aString.
				 (KafkaErrorCode at: topic errorCode) message }).
	^ topic
]

{ #category : 'metadata' }
KafkaCluster >> leaderOf: index in: aTopicName [
	"Tries once, and signals an error when the partition has no leader now."

	^ self brokerNumbered: ((self knownTopicNamed: aTopicName) partitionAt: index) leader
]

{ #category : 'accessing' }
KafkaCluster >> mayCreateTopics: aBoolean [

	mayCreateTopics := aBoolean
]

{ #category : 'metadata' }
KafkaCluster >> metadata [
	"What I know now. Asks when it is old, or when an error said so."

	self isMetadataStale ifTrue: [ self refreshMetadata ].
	^ metadata
]

{ #category : 'private' }
KafkaCluster >> metadataRequestFor: names [

	| request |
	request := KafkaMetadataRequest new.
	request
		allowAutoTopicCreation: mayCreateTopics;
		topics: (names collect: [ :each |
						 KafkaMetadataRequestTopic new
							 name: each;
							 yourself ]).
	^ request
]

{ #category : 'private' }
KafkaCluster >> open: aKafkaPromise to: aKafkaBroker [

	[
		[ aKafkaPromise value: (KafkaConnection to: aKafkaBroker settings: settings) ]
			on: KafkaError
			do: [ :error | aKafkaPromise fail: error ] ]
		on: Error
		do: [ :error | aKafkaPromise fail: (KafkaConnectionError new messageText: error description) ].
	(isClosed and: [ aKafkaPromise value isNotNil ]) ifTrue: [ aKafkaPromise value close ]
]

{ #category : 'connections' }
KafkaCluster >> promiseOfConnectionTo: aKafkaBroker role: aSymbol [
	"Does not wait: a process of its own opens the connection."

	| key old promise |
	key := {
		       aKafkaBroker.
		       aSymbol }.
	guard critical: [
			isClosed ifTrue: [ ^ KafkaPromise failed: self closedError ].
			old := connections at: key ifAbsent: [ nil ].
			(self isUsable: old) ifTrue: [ ^ old ].
			promise := connections at: key put: KafkaPromise new ].
	old ifNotNil: [ old value ifNotNil: [ :connection | connection closeWhenIdle ] ].
	[ self open: promise to: aKafkaBroker ] forkAt: KafkaConnection priority named: 'Kafka opens ' , aKafkaBroker address.
	^ promise
]

{ #category : 'metadata' }
KafkaCluster >> refreshMetadata [
	"When several processes want it at the same time, one asks for all."

	| before |
	before := metadata.
	refreshing critical: [
			metadata == before ifTrue: [
					| names answer |
					names := guard critical: [ topicNames asArray ].
					answer := self askAnyBroker: (self metadataRequestFor: names).
					KafkaServerError signalCode: answer errorCode.
					metadata := KafkaMetadata from: answer after: metadata.
					isStale := false.
					self closeFirstConnections ] ]
]

{ #category : 'retrying' }
KafkaCluster >> retry: aBlock [

	^ self retry: aBlock within: settings retryTimeout
]

{ #category : 'retrying' }
KafkaCluster >> retry: aBlock within: aDuration [
	"When the time is over, signals the last error."

	| start count |
	start := Time millisecondClockValue.
	count := 0.
	[
		| error delay |
		count := count + 1.
		delay := settings retryDelayAfter: count.
		error := [ ^ aBlock value ]
			         on: KafkaError
			         do: [ :each |
					         (each isRetriable and: [ (Time millisecondsSince: start) + delay < aDuration asMilliSeconds ]) ifFalse: [ each pass ].
					         each return: each ].
		error isMetadataStale ifTrue: [ self forgetMetadata ].
		delay milliSeconds wait ] repeat
]

{ #category : 'accessing' }
KafkaCluster >> settings [

	^ settings
]

{ #category : 'initialization' }
KafkaCluster >> settings: aKafkaSettings [

	settings := aKafkaSettings
]

{ #category : 'metadata' }
KafkaCluster >> topicNamed: aString [
	"Tries again for some time when the topic is not known, because it can be new."

	^ self retry: [ self knownTopicNamed: aString ]
]
