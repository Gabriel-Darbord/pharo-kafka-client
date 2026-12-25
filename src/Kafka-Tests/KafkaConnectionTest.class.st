Class {
	#name : 'KafkaConnectionTest',
	#superclass : 'KafkaFakeBrokerTestCase',
	#instVars : [
		'settings',
		'connection'
	],
	#category : 'Kafka-Tests-Connections',
	#package : 'Kafka-Tests',
	#tag : 'Connections'
}

{ #category : 'private' }
KafkaConnectionTest >> connect [

	^ connection := KafkaConnection to: self kafkaBroker settings: settings
]

{ #category : 'running' }
KafkaConnectionTest >> setUp [

	super setUp.
	settings := KafkaSettings new.
	broker leadTopics: #( 'a' ) partitions: 1
]

{ #category : 'running' }
KafkaConnectionTest >> tearDown [

	connection ifNotNil: [ connection close ].
	super tearDown
]

{ #category : 'tests - failures' }
KafkaConnectionTest >> testAnswerCutShort [
	"The answer says that it is whole, and it is not."

	self connect.
	broker mangle: [ :bytes |
			| short |
			short := bytes first: bytes size - 6.
			short at: 4 put: short size - 4.
			short ].
	self should: [ connection ask: KafkaMetadataRequest new ] raise: KafkaDamagedData
]

{ #category : 'tests - failures' }
KafkaConnectionTest >> testAnswerOfTwoGigabytes [
	"Refused before memory is taken for it."

	self connect.
	broker mangle: [ :bytes |
			bytes
				replaceFrom: 1
				to: 4
				with: #[ 16r7F 16rFF 16rFF 16rFF ]
				startingAt: 1;
				yourself ].
	self
		should: [ connection ask: KafkaMetadataRequest new ]
		raise: KafkaDamagedData
		whoseDescriptionIncludes: '2147483647'
		description: 'The size is named'.
	self deny: connection isOpen
]

{ #category : 'tests - failures' }
KafkaConnectionTest >> testAnswerWithAnotherNumber [

	self connect.
	broker mangle: [ :bytes |
			bytes
				at: 8 put: 99;
				yourself ].
	self should: [ connection ask: KafkaMetadataRequest new ] raise: KafkaDamagedData.
	self deny: connection isOpen
]

{ #category : 'tests - versions' }
KafkaConnectionTest >> testBrokerThatDoesNotKnowTheQuestionAboutVersions [
	"It answers error 35 in the first version, with the versions that it knows. I ask again."

	| asked |
	asked := OrderedCollection new.
	broker
		on: KafkaApiVersionsRequest
		do: [ :request :version |
				asked add: version.
				KafkaApiVersionsResponse new
					apiKeys: {
							(broker versionsOf: KafkaApiVersionsRequest from: 0 to: 1).
							(broker versionsOf: KafkaMetadataRequest from: 0 to: 12) };
					errorCode: (version > 1
							 ifTrue: [ 35 ]
							 ifFalse: [ 0 ]);
					yourself ].
	self connect.
	self assert: asked asArray equals: {
			KafkaApiVersionsRequest newestVersion.
			1 }.
	self assert: (connection versionFor: KafkaMetadataRequest) equals: 12
]

{ #category : 'tests - failures' }
KafkaConnectionTest >> testBrokerThatGoesAway [
	"All that wait are told."

	| promises |
	broker
		on: KafkaMetadataRequest
		do: [ nil ].
	self connect.
	promises := (1 to: 3) collect: [ :each | connection send: KafkaMetadataRequest new ].
	broker dropConnections.
	promises do: [ :each | self should: [ each wait: 5 seconds ] raise: KafkaConnectionError ].
	self deny: connection isUsable.
	self should: [ connection ask: KafkaMetadataRequest new ] raise: KafkaConnectionError
]

{ #category : 'tests - closing' }
KafkaConnectionTest >> testClose [

	| promise |
	broker
		on: KafkaMetadataRequest
		do: [ nil ].
	self connect.
	promise := connection send: KafkaMetadataRequest new.
	connection close.
	self should: [ promise wait ] raise: KafkaClosed.
	self should: [ connection ask: KafkaMetadataRequest new ] raise: KafkaClosed
]

{ #category : 'tests - closing' }
KafkaConnectionTest >> testCloseWhenIdle [

	| gate promise |
	gate := Semaphore new.
	broker
		on: KafkaMetadataRequest
		do: [
				gate wait.
				broker metadataOf: #( 'a' ) partitions: 1 ].
	self connect.
	promise := connection send: KafkaMetadataRequest new.
	connection closeWhenIdle.
	self assert: connection isOpen.
	gate signal.
	self assert: (promise wait: 5 seconds) topics size equals: 1.
	self assert: [ connection isOpen not ] becomesTrueWithin: 5 seconds
]

{ #category : 'tests - versions' }
KafkaConnectionTest >> testFeatures [

	broker
		on: KafkaApiVersionsRequest
		do: [
				broker allVersions
					finalizedFeatures: { (KafkaApiVersionsResponseFinalizedFeatureKey new
							 name: 'transaction.version';
							 maxVersionLevel: 2;
							 yourself) };
					yourself ].
	self connect.
	self assert: (connection levelOf: 'transaction.version') equals: 2.
	self assert: (connection levelOf: 'something.else') equals: 0
]

{ #category : 'tests - failures' }
KafkaConnectionTest >> testLateAnswer [

	settings requestTimeout: 200 milliSeconds.
	broker
		on: KafkaMetadataRequest
		do: [ nil ].
	self connect.
	self should: [ connection ask: KafkaMetadataRequest new ] raise: KafkaTimeout.
	self deny: connection isOpen
]

{ #category : 'tests - failures' }
KafkaConnectionTest >> testNobodyListens [

	| address |
	address := self kafkaBroker.
	broker stop.
	self should: [ KafkaConnection to: address settings: settings ] raise: KafkaConnectionError
]

{ #category : 'tests - versions' }
KafkaConnectionTest >> testRequestThatTheBrokerDoesNotKnow [

	broker
		on: KafkaApiVersionsRequest
		do: [
				KafkaApiVersionsResponse new
					apiKeys: { (broker versionsOf: KafkaFetchRequest from: 0 to: 2) };
					yourself ].
	self connect.
	self should: [ connection ask: KafkaMetadataRequest new ] raise: KafkaNotSupported.
	self should: [ connection ask: KafkaFetchRequest new ] raise: KafkaNotSupported
]

{ #category : 'tests - requests' }
KafkaConnectionTest >> testSeveralRequestsAtOnce [
	"All are sent before the first is answered."

	| gate promises |
	gate := Semaphore new.
	broker
		on: KafkaFindCoordinatorRequest
		do: [
				gate wait.
				KafkaFindCoordinatorResponse new ].
	self connect.
	promises := (1 to: 20) collect: [ :each |
			            connection send: (KafkaFindCoordinatorRequest new
					             coordinatorKeys: { each printString };
					             yourself) ].
	promises do: [ :each | self deny: each isDone ].
	20 timesRepeat: [ gate signal ].
	promises do: [ :each | each wait: 5 seconds ].
	self
		assert: ((broker requestsOf: KafkaFindCoordinatorRequest) collect: [ :each | each coordinatorKeys first ])
		equals: ((1 to: 20) collect: [ :each | each printString ])
]

{ #category : 'tests - failures' }
KafkaConnectionTest >> testUnknownHost [

	self
		should: [ KafkaConnection to: (KafkaBroker fromString: 'nowhere.invalid:9092') settings: settings ]
		raise: KafkaConnectionError
]

{ #category : 'tests - versions' }
KafkaConnectionTest >> testVersionsAreAgreed [

	broker
		on: KafkaApiVersionsRequest
		do: [
				KafkaApiVersionsResponse new
					apiKeys: {
							(broker versionsOf: KafkaMetadataRequest from: 0 to: 12).
							(broker versionsOf: KafkaFetchRequest from: 4 to: 999) };
					yourself ].
	self connect.
	self assert: (connection versionFor: KafkaMetadataRequest) equals: 12.
	self assert: (connection versionFor: KafkaFetchRequest) equals: KafkaFetchRequest newestVersion.
	self assert: (connection versionFor: KafkaFetchRequest atMost: 12) equals: 12
]
