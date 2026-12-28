"
I check what the tabs of the inspector show, without a window.
"
Class {
	#name : 'KafkaInspectorTest',
	#superclass : 'KafkaFakeBrokerTestCase',
	#instVars : [
		'administration',
		'topics'
	],
	#category : 'Kafka-Inspector-Tests',
	#package : 'Kafka-Inspector-Tests'
}

{ #category : 'private' }
KafkaInspectorTest >> builder [

	^ SpPresenterBuilder newApplication: SpApplication new
]

{ #category : 'private' }
KafkaInspectorTest >> cellsOf: aTablePresenter [

	^ aTablePresenter items collect: [ :row | aTablePresenter columns collect: [ :each | each readObject: row ] as: Array ] as: Array
]

{ #category : 'running' }
KafkaInspectorTest >> setUp [

	super setUp.
	topics := KafkaFakeTopics on: broker topics: #( 'fruits' ) partitions: 2.
	administration := KafkaAdministration on: broker address
]

{ #category : 'running' }
KafkaInspectorTest >> tearDown [

	administration ifNotNil: [ administration close ].
	super tearDown
]

{ #category : 'tests' }
KafkaInspectorTest >> testHeadersOfARecord [

	| record |
	record := KafkaRecord to: 'fruits' value: 'x'.
	record headerAt: 'language' put: 'en' utf8Encoded.
	self assert: (self cellsOf: (record inspectionHeaders: self builder)) equals: #( #( 'language' 'en' ) )
]

{ #category : 'tests' }
KafkaInspectorTest >> testPartitionsOfATopic [

	self
		assert:
		((self cellsOf: ((administration topicNamed: 'fruits') inspectionPartitions: self builder)) collect: [ :each | each first: 2 ])
		equals: #( #( '0' '1' ) #( '1' '1' ) )
]

{ #category : 'tests' }
KafkaInspectorTest >> testPlacesOfAGroup [

	| group |
	group := KafkaGroup new.
	group setPlaces: {
			(KafkaGroupPlace
				 partition: 'fruits' -> 0
				 offset: 3
				 end: 10
				 member: nil).
			(KafkaGroupPlace
				 partition: 'fruits' -> 1
				 offset: nil
				 end: 10
				 member: nil) }.
	self
		assert: (self cellsOf: (group inspectionPlaces: self builder))
		equals: #( #( 'fruits' '0' '3' '10' '7' '' ) #( 'fruits' '1' '-' '10' '-' '' ) )
]

{ #category : 'tests' }
KafkaInspectorTest >> testRecordsOfATopic [
	"The newest first, without their times."

	| topic |
	topics
		add: #( 'pear' 'apple' ) to: 'fruits' at: 1;
		add: #( 'plum' ) to: 'fruits' at: 0.
	topic := administration topicNamed: 'fruits'.
	self
		assertCollection: ((self cellsOf: (topic inspectionRecords: self builder)) collect: [ :each | each second -> each fourth ])
		hasSameElements: {
				('1:0' -> 'pear').
				('1:1' -> 'apple').
				('0:0' -> 'plum') }
]

{ #category : 'tests' }
KafkaInspectorTest >> testSettingsOfATopic [

	broker
		on: KafkaDescribeConfigsRequest
		do: [
				KafkaDescribeConfigsResponse new
					results: { (KafkaDescribeConfigsResponseResult new
							 configs: (#( #( 'retention.ms' '1000' 1 ) #( 'cleanup.policy' nil 5 ) ) collect: [ :each |
											  KafkaDescribeConfigsResponseResourceResult new
												  name: each first;
												  value: each second;
												  configSource: each third;
												  yourself ]);
							 yourself) };
					yourself ].
	self
		assert: (self cellsOf: ((administration topicNamed: 'fruits') inspectionSettings: self builder))
		equals: #( #( 'cleanup.policy' '' #default ) #( 'retention.ms' '1000' #topic ) )
]

{ #category : 'tests' }
KafkaInspectorTest >> testTopics [

	self assert: (self cellsOf: (administration inspectionTopics: self builder)) equals: #( #( 'fruits' '2' ) )
]

{ #category : 'tests' }
KafkaInspectorTest >> testValueOfARecord [

	| record |
	record := KafkaRecord to: 'fruits' value: 'crème' utf8Encoded.
	self assert: (record inspectionValue: self builder) text equals: 'crème'.
	record value: #[ 255 0 ].
	self assert: record inspectorValue equals: '#[255 0]'.
	record value: 42.
	self assert: record inspectorValue equals: '42'.
	self assert: record inspectorKey equals: ''.
	self assert: record inspectorTime equals: ''
]
