"
I am a server that speaks the protocol of Apache Kafka, for the tests. I keep no records: a test says what I answer to each kind of request.

```
broker := KafkaFakeBroker new start.
broker on: KafkaMetadataRequest do: [ :request :version | KafkaMetadataResponse new ].
KafkaCluster on: broker address.
broker stop
```

I answer the question about versions by myself, with the versions that the client knows.

- answers: from the class of a request to a block with the request and the version. The block answers the response, or nil to stay silent;
- requests: all the requests that came, the oldest first;
- ids: from the name of a topic to its id;
- mangler: changes the bytes of an answer before they leave, nil when they stay as they are.
"
Class {
	#name : 'KafkaFakeBroker',
	#superclass : 'Object',
	#instVars : [
		'listener',
		'process',
		'answers',
		'requests',
		'connections',
		'guard',
		'mangler',
		'ids'
	],
	#category : 'Kafka-Tests-Broker',
	#package : 'Kafka-Tests',
	#tag : 'Broker'
}

{ #category : 'private' }
KafkaFakeBroker >> acceptOne [

	(listener waitForAcceptFor: 1 ifClosed: [ nil ] ifTimedOut: [ nil ]) ifNotNil: [ :socket |
			guard critical: [ connections add: socket ].
			[ self serve: (KafkaSocketTransport new socket: socket) ]
				forkAt: Processor userInterruptPriority
				named: 'Kafka fake connection' ]
]

{ #category : 'accessing' }
KafkaFakeBroker >> address [

	^ '127.0.0.1:' , self port printString
]

{ #category : 'answering' }
KafkaFakeBroker >> allVersions [

	| response |
	response := KafkaApiVersionsResponse new.
	response apiKeys:
		(KafkaRequest subclasses collect: [ :each | self versionsOf: each from: each oldestVersion to: each newestVersion ]).
	^ response
]

{ #category : 'answering' }
KafkaFakeBroker >> beCoordinator [
	"Of every group and transaction."

	self
		on: KafkaFindCoordinatorRequest
		do: [ :request |
				KafkaFindCoordinatorResponse new
					coordinators: (request coordinatorKeys collect: [ :each |
									 KafkaFindCoordinatorResponseCoordinator new
										 key: each;
										 nodeId: 1;
										 host: '127.0.0.1';
										 port: self port;
										 yourself ]);
					yourself ]
]

{ #category : 'starting' }
KafkaFakeBroker >> dropConnections [
	"As a broker does that goes away. It still takes new ones."

	(guard critical: [ connections copy ]) do: [ :each | each destroy ]
]

{ #category : 'answering' }
KafkaFakeBroker >> feature: aString level: anInteger [

	self
		on: KafkaApiVersionsRequest
		do: [
				self allVersions
					finalizedFeatures: { (KafkaApiVersionsResponseFinalizedFeatureKey new
							 name: aString;
							 maxVersionLevel: anInteger;
							 minVersionLevel: 0;
							 yourself) };
					yourself ]
]

{ #category : 'answering' }
KafkaFakeBroker >> idOf: aTopicName [
	"Always the same for the same name, until #renewIdOf:."

	^ guard critical: [
			  ids at: aTopicName ifAbsentPut: [
					  UUID new
						  uuidData: (aTopicName utf8Encoded , (ByteArray new: 16 withAll: 1) first: 16);
						  yourself ] ]
]

{ #category : 'initialization' }
KafkaFakeBroker >> initialize [

	super initialize.
	guard := Semaphore forMutualExclusion.
	answers := Dictionary new.
	requests := OrderedCollection new.
	connections := OrderedCollection new.
	ids := Dictionary new.
	self
		on: KafkaApiVersionsRequest
		do: [ :request :version | self allVersions ]
]

{ #category : 'answering' }
KafkaFakeBroker >> leadTopics: names partitions: count [
	"I am the only broker, and lead all the partitions."

	self
		on: KafkaMetadataRequest
		do: [ :request :version | self metadataOf: names partitions: count ]
]

{ #category : 'answering' }
KafkaFakeBroker >> mangle: aBlock [
	"The block has the bytes of a whole answer, with its size, and answers those to send."

	mangler := aBlock
]

{ #category : 'answering' }
KafkaFakeBroker >> metadataOf: names partitions: count [
	"The names of the topics that Apache Kafka has for itself begin with two underscores."

	| response |
	response := KafkaMetadataResponse new.
	response
		brokers: { (KafkaMetadataResponseBroker new
				 nodeId: 1;
				 host: '127.0.0.1';
				 port: self port;
				 yourself) };
		topics: (names collect: [ :name |
					 KafkaMetadataResponseTopic new
						 name: name;
						 topicId: (self idOf: name);
						 isInternal: (name beginsWith: '__');
						 partitions: ((0 to: count - 1) collect: [ :index |
										  KafkaMetadataResponsePartition new
											  partitionIndex: index;
											  leaderId: 1;
											  leaderEpoch: 0;
											  yourself ]);
						 yourself ]).
	^ response
]

{ #category : 'accessing' }
KafkaFakeBroker >> numberOfConnections [

	^ guard critical: [ connections count: [ :each | each isConnected ] ]
]

{ #category : 'answering' }
KafkaFakeBroker >> on: aRequestClass do: aBlock [

	answers at: aRequestClass put: aBlock
]

{ #category : 'accessing' }
KafkaFakeBroker >> port [

	^ listener localPort
]

{ #category : 'private' }
KafkaFakeBroker >> receive: count from: aTransport [
	"nil when the client has gone."

	| bytes start |
	bytes := ByteArray new: count.
	start := 1.
	[ start <= count ] whileTrue: [
			| size |
			size := aTransport receiveInto: bytes startingAt: start.
			start := start + size.
			size = 0 ifTrue: [
					aTransport isOpen ifFalse: [ ^ nil ].
					aTransport waitForInput: 100 ] ].
	^ bytes
]

{ #category : 'answering' }
KafkaFakeBroker >> renewIdOf: aTopicName [
	"As when a topic is deleted and made again."

	guard critical: [ ids at: aTopicName put: UUID new ]
]

{ #category : 'accessing' }
KafkaFakeBroker >> requests [

	^ guard critical: [ requests asArray ]
]

{ #category : 'accessing' }
KafkaFakeBroker >> requestsOf: aRequestClass [

	^ self requests select: [ :each | each class = aRequestClass ]
]

{ #category : 'private' }
KafkaFakeBroker >> send: aKafkaResponse version: aVersion to: correlationId over: aTransport [
	"A broker that does not know the version of the question about versions answers in the first one."

	| writer header version bytes |
	version := (aKafkaResponse class = KafkaApiVersionsResponse and: [ aKafkaResponse errorCode = 35 ])
		           ifTrue: [ 0 ]
		           ifFalse: [ aVersion ].
	header := KafkaResponseHeader new.
	header correlationId: correlationId.
	writer := KafkaWriter new.
	writer int32: 0.
	header
		writeAllOn: writer
		version: ((aKafkaResponse class ~= KafkaApiVersionsResponse and: [ aKafkaResponse class isFlexible: version ])
				 ifTrue: [ 1 ]
				 ifFalse: [ 0 ]).
	aKafkaResponse writeAllOn: writer version: version.
	writer int32: writer size - 4 at: 1.
	bytes := writer contents.
	mangler ifNotNil: [ bytes := mangler value: bytes ].
	[ aTransport send: bytes count: bytes size within: 5 seconds ]
		on: KafkaConnectionError
		do: [ "The client has gone" ]
]

{ #category : 'private' }
KafkaFakeBroker >> serve: aTransport [

	[ aTransport isOpen ] whileTrue: [
			| size |
			size := self receive: 4 from: aTransport.
			size ifNil: [ ^ aTransport close ].
			(self receive: (KafkaReader on: size) int32 from: aTransport) ifNotNil: [ :bytes | self take: bytes from: aTransport ] ]
]

{ #category : 'starting' }
KafkaFakeBroker >> start [

	^ self startOn: 0
]

{ #category : 'starting' }
KafkaFakeBroker >> startOn: aPort [
	"0 takes a free port."

	listener := Socket newTCP.
	listener setOption: 'SO_REUSEADDR' value: true.
	listener listenOn: aPort backlogSize: 10 interface: (SocketAddress fromDottedString: '127.0.0.1').
	process := [ [ self acceptOne ] repeat ] forkAt: Processor userInterruptPriority named: 'Kafka fake broker'
]

{ #category : 'starting' }
KafkaFakeBroker >> stop [

	process ifNotNil: [ process terminate ].
	listener ifNotNil: [ listener destroy ].
	self dropConnections
]

{ #category : 'private' }
KafkaFakeBroker >> take: aByteArray from: aTransport [

	| class version header request response reader |
	reader := KafkaReader on: aByteArray.
	class := KafkaRequest withApiKey: reader int16 ifNone: [ self error: 'There is no such request' ].
	version := reader int16.
	reader := KafkaReader on: aByteArray.
	header := KafkaRequestHeader readAllFrom: reader version: ((class isFlexible: version)
			           ifTrue: [ 2 ]
			           ifFalse: [ 1 ]).
	request := class readAllFrom: reader version: version.
	guard critical: [ requests add: request ].
	response := (answers at: class ifAbsent: [ ^ self ]) cull: request cull: version.
	response ifNotNil: [
			self
				send: response
				version: version
				to: header correlationId
				over: aTransport ]
]

{ #category : 'answering' }
KafkaFakeBroker >> versionsOf: aRequestClass from: oldest to: newest [

	^ KafkaApiVersionsResponseApiVersion new
		  apiKey: aRequestClass apiKey;
		  minVersion: oldest;
		  maxVersion: newest;
		  yourself
]
