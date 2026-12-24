"
I say which packages the client for Apache Kafka has, and what they need.

- Core: the client. It needs nothing but Pharo.
- Generator: what writes the classes of the messages. Only who changes them needs it.
- Tests: the tests that need no broker. They read their data in the clone.

```smalltalk
Metacello new
	baseline: 'Kafka';
	repository: 'github://Gabriel-Darbord/pharo-kafka-client:main/src';
	load
```
"
Class {
	#name : 'BaselineOfKafka',
	#superclass : 'BaselineOf',
	#category : 'BaselineOfKafka',
	#package : 'BaselineOfKafka'
}

{ #category : 'baselines' }
BaselineOfKafka >> baseline: spec [

	<baseline>
	spec for: #common do: [
			self
				packages: spec;
				groups: spec ]
]

{ #category : 'baselines' }
BaselineOfKafka >> groups: spec [

	spec
		group: 'Core' with: #( 'Kafka' );
		group: 'Generator' with: #( 'Core' 'Kafka-Generator' );
		group: 'Tests' with: #( 'Generator' 'Kafka-Checks' 'Kafka-Tests' );
		group: 'default' with: #( 'Core' )
]

{ #category : 'baselines' }
BaselineOfKafka >> packages: spec [

	spec
		package: 'Kafka-Protocol';
		package: 'Kafka-Messages' with: [ spec requires: #( 'Kafka-Protocol' ) ];
		package: 'Kafka' with: [ spec requires: #( 'Kafka-Messages' ) ];
		package: 'Kafka-Generator' with: [ spec requires: #( 'Kafka-Messages' ) ];
		package: 'Kafka-Checks' with: [ spec requires: #( 'Kafka' 'Kafka-Generator' ) ];
		package: 'Kafka-Tests' with: [ spec requires: #( 'Kafka-Checks' ) ]
]
