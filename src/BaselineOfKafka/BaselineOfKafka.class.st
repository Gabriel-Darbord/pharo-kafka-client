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
				projects: spec;
				packages: spec;
				groups: spec ]
]

{ #category : 'baselines' }
BaselineOfKafka >> groups: spec [

	spec
		group: 'Core' with: #( 'Kafka' );
		group: 'Inspector' with: #( 'Core' 'Kafka-Inspector' );
		group: 'Zstandard' with: #( 'Core' 'Kafka-Zstandard' );
		group: 'LZ4' with: #( 'Core' 'Kafka-LZ4' );
		group: 'TLS' with: #( 'Core' 'Kafka-TLS' );
		group: 'Generator' with: #( 'Core' 'Kafka-Generator' );
		group: 'Tests' with: #( 'Generator' 'Inspector' 'Kafka-Checks' 'Kafka-Tests' 'Kafka-Inspector-Tests' );
		group: 'Compression-Tests' with: #( 'Tests' 'Zstandard' 'LZ4' 'Kafka-Compression-Tests' );
		group: 'Broker-Tests' with: #( 'Tests' 'TLS' 'Kafka-Broker-Tests' );
		group: 'default' with: #( 'Core' 'Inspector' )
]

{ #category : 'baselines' }
BaselineOfKafka >> packages: spec [

	spec
		package: 'Kafka-Protocol';
		package: 'Kafka-Messages' with: [ spec requires: #( 'Kafka-Protocol' ) ];
		package: 'Kafka' with: [ spec requires: #( 'Kafka-Messages' ) ];
		package: 'Kafka-Inspector' with: [ spec requires: #( 'Kafka' ) ];
		package: 'Kafka-Zstandard' with: [ spec requires: #( 'Kafka' 'LibZstd' ) ];
		package: 'Kafka-LZ4' with: [ spec requires: #( 'Kafka' 'LZ4Tools' ) ];
		package: 'Kafka-TLS' with: [ spec requires: #( 'Kafka' 'HTTP2' ) ];
		package: 'Kafka-Generator' with: [ spec requires: #( 'Kafka-Messages' ) ];
		package: 'Kafka-Checks' with: [ spec requires: #( 'Kafka' 'Kafka-Generator' ) ];
		package: 'Kafka-Tests' with: [ spec requires: #( 'Kafka-Checks' ) ];
		package: 'Kafka-Inspector-Tests' with: [ spec requires: #( 'Kafka-Inspector' 'Kafka-Tests' ) ];
		package: 'Kafka-Compression-Tests' with: [ spec requires: #( 'Kafka-Zstandard' 'Kafka-LZ4' 'Kafka-Tests' ) ];
		package: 'Kafka-Broker-Tests' with: [ spec requires: #( 'Kafka-Tests' 'Kafka-TLS' 'Testcontainers' 'Avro' ) ]
]

{ #category : 'baselines' }
BaselineOfKafka >> projects: spec [

	spec
		baseline: 'LibZstd'
		with: [ spec repository: 'github://Gabriel-Darbord/pharo-zstd:8694275a502cd8f2222bea820dc93183b50d9f9b/src' ];
		baseline: 'LZ4Tools' with: [ spec repository: 'github://svenvc/pharo-lz4-tools:6d87d83ac6b9b649d47e0855e86964eeeb07b306' ];
		baseline: 'HTTP2' with: [
				spec
					repository: 'github://Gabriel-Darbord/pharo-http2:363aba731fe6a1ccee571614ea34c09fcf082b09/src';
					loads: 'HTTP2-TLS' ];
		baseline: 'Testcontainers'
		with: [ spec repository: 'github://Gabriel-Darbord/pharo-testcontainers:530715879cad23fa812eff8b59bade5914c63c5e/src' ];
		baseline: 'Avro' with: [ spec repository: 'github://Gabriel-Darbord/pharo-avro:376691f1491a72e24cc2907d2d6f7a6b6eef4745/src' ]
]
