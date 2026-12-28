"
I am a schema registry of Confluent in a container, for the example with Avro. I keep my schemas in the KafkaTestBroker, and share its network: it exposes my port.

```
(AvroSchemaRegistry on: 'http://' , KafkaTestRegistry current address) subjects
```
"
Class {
	#name : 'KafkaTestRegistry',
	#superclass : 'TCContainerResource',
	#category : 'Kafka-Broker-Tests-Brokers',
	#package : 'Kafka-Broker-Tests',
	#tag : 'Brokers'
}

{ #category : 'accessing' }
KafkaTestRegistry class >> resources [

	^ { KafkaTestBroker }
]

{ #category : 'accessing' }
KafkaTestRegistry >> address [

	^ KafkaTestBroker current registryAddress
]

{ #category : 'testing' }
KafkaTestRegistry >> canRegister [

	^ [
		  ((AvroSchemaRegistry on: 'http://' , self address) subject: 'ready') register: (AvroSchema fromString: '"string"').
		  true ]
		  on: AvroRegistryUnavailableError
		  do: [ false ]
]

{ #category : 'instance creation' }
KafkaTestRegistry >> newContainer [

	^ (KafkaTestBroker current containerBeside:
			   'confluentinc/cp-schema-registry:8.4.1@sha256:fbc6b579ae0df2a978871653f868f6a6c398ebb305e53745a7b36dd13b8adc87')
		  entrypoint: #( '/etc/confluent/docker/run' );
		  environmentAt: 'SCHEMA_REGISTRY_HOST_NAME' put: 'localhost';
		  environmentAt: 'SCHEMA_REGISTRY_LISTENERS' put: 'http://0.0.0.0:8081';
		  environmentAt: 'SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS' put: KafkaTestBroker current innerAddress;
		  yourself
]

{ #category : 'running' }
KafkaTestRegistry >> prepareContainer: aContainer [
	"The registry can answer before it can write."

	| end |
	end := DateAndTime now + 2 minutes.
	[ self canRegister ] whileFalse: [
			DateAndTime now > end ifTrue: [ ^ self error: 'The registry does not start' ].
			200 milliSeconds wait ]
]
