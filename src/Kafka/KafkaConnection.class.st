"
I am a connection to one broker. Several requests can be on their way at once: a process of mine reads the answers, and gives each to the one that waits for it.

```
connection := KafkaConnection to: (KafkaBroker fromString: 'localhost:9092') settings: KafkaSettings new.
(connection ask: KafkaMetadataRequest new) brokers.
connection close
```

#send: answers a KafkaPromise at once, and #ask: waits for the answer. I write each request in the newest version that both the broker and I know.

A broker answers in the order of the requests, and handles them one after the other. A request that waits at the broker makes the later ones wait too.

When something goes wrong, all the requests on their way fail with the same error, and I am of no more use. KafkaCluster then makes another connection.

- versions: from the number of a request to the oldest and the newest version of the broker;
- features: from the name of a feature of the cluster to its level;
- pending: the requests on their way, the oldest first;
- failure: why I ended, nil while I work;
- sessionEnd: when the broker wants another authentication, nil when it does not.
"
Class {
	#name : 'KafkaConnection',
	#superclass : 'Object',
	#instVars : [
		'broker',
		'settings',
		'transport',
		'versions',
		'features',
		'sending',
		'writer',
		'pending',
		'lastCorrelationId',
		'failure',
		'sessionEnd',
		'guard',
		'closesWhenIdle'
	],
	#category : 'Kafka-Connections',
	#package : 'Kafka',
	#tag : 'Connections'
}

{ #category : 'accessing' }
KafkaConnection class >> priority [
	"Above the user's processes, so that a long computation does not make the broker believe that the client is gone."

	^ Processor userInterruptPriority
]

{ #category : 'instance creation' }
KafkaConnection class >> to: aKafkaBroker settings: aKafkaSettings [
	"Opens the connection. The versions are agreed, and the broker knows who I am, when this answers."

	^ self new
		  setBroker: aKafkaBroker settings: aKafkaSettings;
		  open;
		  yourself
]

{ #category : 'opening' }
KafkaConnection >> agreeOnVersions [
	"A broker that is older than my question says which versions of it it knows, and I ask again."

	| request answer newest |
	request := KafkaApiVersionsRequest new.
	request
		clientSoftwareName: 'pharo-kafka-client';
		clientSoftwareVersion: SystemVersion current major printString.
	answer := (self send: request version: KafkaApiVersionsRequest newestVersion within: settings requestTimeout) wait.
	answer errorCode = 35 ifTrue: [
			newest := answer apiKeys
				          detect: [ :each | each apiKey = KafkaApiVersionsRequest apiKey ]
				          ifFound: [ :range | range maxVersion min: KafkaApiVersionsRequest newestVersion ]
				          ifNone: [ 0 ].
			answer := (self send: request version: newest within: settings requestTimeout) wait ].
	KafkaServerError signalCode: answer errorCode.
	versions := answer apiKeys collect: [ :each | each apiKey -> (each minVersion -> each maxVersion) ] as: Dictionary.
	features := answer finalizedFeatures collect: [ :each | each name -> each maxVersionLevel ] as: Dictionary
]

{ #category : 'requests' }
KafkaConnection >> ask: aKafkaRequest [
	"Waits for the answer."

	^ (self send: aKafkaRequest) wait
]

{ #category : 'opening' }
KafkaConnection >> authenticateWith: anAuthentication [
	"The broker can end a session after some time. I stop taking requests a little earlier."

	| lifetime |
	lifetime := anAuthentication authenticate: self.
	lifetime > 0 ifTrue: [ sessionEnd := Time millisecondClockValue + (lifetime * 9 // 10) ]
]

{ #category : 'accessing' }
KafkaConnection >> broker [

	^ broker
]

{ #category : 'closing' }
KafkaConnection >> close [

	self failWith: (KafkaClosed new messageText: ('The connection to the {1} was closed' format: { broker }))
]

{ #category : 'private' }
KafkaConnection >> closeIfIdle [

	(closesWhenIdle and: [ guard critical: [ pending isEmpty ] ]) ifTrue: [ self close ]
]

{ #category : 'closing' }
KafkaConnection >> closeWhenIdle [
	"The requests on their way still get their answers."

	closesWhenIdle := true.
	self closeIfIdle
]

{ #category : 'private' }
KafkaConnection >> failWith: aKafkaError [

	| lost |
	guard critical: [
			failure ifNil: [ failure := aKafkaError ].
			lost := pending.
			pending := OrderedCollection new ].
	transport close.
	lost do: [ :each | each promise fail: failure ]
]

{ #category : 'accessing' }
KafkaConnection >> failure [
	"Why I ended, nil while I work."

	^ failure
]

{ #category : 'initialization' }
KafkaConnection >> initialize [

	super initialize.
	versions := Dictionary new.
	features := Dictionary new.
	sending := Semaphore forMutualExclusion.
	guard := Semaphore forMutualExclusion.
	writer := KafkaWriter new.
	pending := OrderedCollection new.
	lastCorrelationId := 0.
	closesWhenIdle := false
]

{ #category : 'private - reading' }
KafkaConnection >> isAlertOfTLS: aByteArray [
	"What a listener with TLS says to a client without it: the type 21, then the version 3 of TLS."

	^ aByteArray first = 21 and: [ aByteArray second = 3 ]
]

{ #category : 'testing' }
KafkaConnection >> isOpen [

	^ failure isNil
]

{ #category : 'testing' }
KafkaConnection >> isUsable [
	"Whether a new request can go through me."

	^ self isOpen and: [ sessionEnd isNil or: [ Time millisecondClockValue < sessionEnd ] ]
]

{ #category : 'private' }
KafkaConnection >> keep: aPendingRequest [
	"Answers whether I still work. If not, the request has failed already."

	guard critical: [
			failure ifNil: [
					pending add: aPendingRequest.
					^ true ] ].
	aPendingRequest promise fail: failure.
	^ false
]

{ #category : 'accessing' }
KafkaConnection >> levelOf: aFeature [
	"The level of a feature of the cluster, 0 when the cluster does not have it."

	^ features at: aFeature ifAbsent: [ 0 ]
]

{ #category : 'private - reading' }
KafkaConnection >> nextFrame [
	"The size is refused before anything is made for it."

	| start size |
	start := self receive: 4.
	size := (KafkaReader on: start) int32.
	(size between: 4 and: settings maximumResponseSize) ifFalse: [
			(self isAlertOfTLS: start) ifTrue: [
				KafkaNotSupported signal: ('The {1} speaks TLS, and the settings do not say so' format: { broker }) ].
			KafkaDamagedData signal: ('The {1} announces an answer of {2} bytes. The limit is {3}' format: {
						 broker.
						 size.
						 settings maximumResponseSize }) ].
	^ self receive: size
]

{ #category : 'opening' }
KafkaConnection >> open [

	transport := settings openTransportTo: broker.
	[
		([ self readAnswers ] newProcess
			 priority: self class priority;
			 name: 'Kafka answers of ' , broker address) resume.
		self agreeOnVersions.
		settings authentication ifNotNil: [ :authentication | self authenticateWith: authentication ] ] ifCurtailed: [ self close ]
]

{ #category : 'printing' }
KafkaConnection >> printOn: aStream [

	super printOn: aStream.
	aStream
		nextPutAll: ' to ';
		print: broker
]

{ #category : 'private - reading' }
KafkaConnection >> readAnswers [
	"This is what my process does. Whatever goes wrong, those who wait are told."

	[
		[ [ self isOpen ] whileTrue: [ self take: self nextFrame ] ]
			on: KafkaError
			do: [ :error | self failWith: error ] ]
		on: Error
		do: [ :error | self failWith: (KafkaError new messageText: error description) ]
]

{ #category : 'private - reading' }
KafkaConnection >> receive: count [

	| bytes start |
	bytes := ByteArray new: count.
	start := 1.
	[ start <= count ] whileTrue: [
			| size |
			size := transport receiveInto: bytes startingAt: start.
			start := start + size.
			size = 0 ifTrue: [ self waitForInput ] ].
	^ bytes
]

{ #category : 'requests' }
KafkaConnection >> send: aKafkaRequest [
	"Answers a KafkaPromise."

	^ self send: aKafkaRequest version: (self versionFor: aKafkaRequest class) within: settings requestTimeout
]

{ #category : 'requests' }
KafkaConnection >> send: aKafkaRequest version: version within: aDuration [
	"When the time is over, the whole connection ends, because the answers come in the order of the requests."

	| request |
	sending critical: [
			failure ifNotNil: [ ^ KafkaPromise failed: failure ].
			self write: aKafkaRequest version: version.
			request := KafkaPendingRequest
				           id: lastCorrelationId
				           request: aKafkaRequest class
				           version: version
				           within: aDuration.
			(self keep: request) ifTrue: [ self sendWritten ] ].
	^ request promise
]

{ #category : 'requests' }
KafkaConnection >> sendWithoutAnswer: aKafkaRequest version: version [
	"A producer that wants no confirmation gets no answer at all."

	sending critical: [
			failure ifNotNil: [ ^ KafkaPromise failed: failure ].
			self write: aKafkaRequest version: version.
			self sendWritten.
			^ failure ifNil: [ KafkaPromise value: nil ] ifNotNil: [ KafkaPromise failed: failure ] ]
]

{ #category : 'private - writing' }
KafkaConnection >> sendWritten [

	[ transport send: writer bytes count: writer size within: settings requestTimeout ]
		on: KafkaError
		do: [ :error | self failWith: error ]
]

{ #category : 'initialization' }
KafkaConnection >> setBroker: aKafkaBroker settings: aKafkaSettings [

	broker := aKafkaBroker.
	settings := aKafkaSettings
]

{ #category : 'private - reading' }
KafkaConnection >> take: aByteArray [

	| request |
	request := guard critical: [ pending isEmpty ifFalse: [ pending first ] ].
	request ifNil: [ KafkaDamagedData signal: ('The {1} sent an answer without a question' format: { broker }) ].
	request answer: aByteArray.
	guard critical: [ pending remove: request ifAbsent: [ ] ].
	self closeIfIdle
]

{ #category : 'versions' }
KafkaConnection >> versionFor: aRequestClass [
	"The newest version that both of us know."

	^ self versionFor: aRequestClass atMost: aRequestClass newestVersion
]

{ #category : 'versions' }
KafkaConnection >> versionFor: aRequestClass atMost: aVersion [

	| range newest |
	range := versions at: aRequestClass apiKey ifAbsent: [
			         KafkaNotSupported signal: ('The {1} does not know the request {2}' format: {
						          broker.
						          aRequestClass name }) ].
	newest := range value min: aVersion.
	newest < (range key max: aRequestClass oldestVersion) ifTrue: [
			KafkaNotSupported signal: ('The {1} knows {2} in the versions {3}-{4}, and this client needs {5}-{6}' format: {
						 broker.
						 aRequestClass name.
						 range key.
						 range value.
						 aRequestClass oldestVersion.
						 aVersion }) ].
	^ newest
]

{ #category : 'private - reading' }
KafkaConnection >> waitForInput [
	"Wakes at least once in a second to see whether an answer is late."

	transport isOpen ifFalse: [ KafkaConnectionError signal: ('The {1} has closed the connection' format: { broker }) ].
	(guard critical: [ pending detect: [ :each | each isLate ] ifNone: [ nil ] ]) ifNotNil: [ :late |
			KafkaTimeout signal: ('The {1} did not send a {2} in time' format: {
						 broker.
						 late responseClass name }) ].
	transport waitForInput: 1000
]

{ #category : 'private - writing' }
KafkaConnection >> write: aKafkaRequest version: version [
	"The size comes first, and is known at the end."

	| header |
	lastCorrelationId := lastCorrelationId + 1 bitAnd: 16r7FFFFFFF.
	header := KafkaRequestHeader new.
	header
		requestApiKey: aKafkaRequest class apiKey;
		requestApiVersion: version;
		correlationId: lastCorrelationId;
		clientId: settings clientId.
	writer
		reset;
		flexible: false;
		int32: 0.
	header writeAllOn: writer version: ((aKafkaRequest class isFlexible: version)
			 ifTrue: [ 2 ]
			 ifFalse: [ 1 ]).
	aKafkaRequest writeAllOn: writer version: version.
	writer int32: writer size - 4 at: 1
]
