"
I am a container that builds the programs in checks/java, and runs them. They use the official client of Apache Kafka.

```
KafkaJavaPrograms current run: 'messages-make /exchange/java.jsonl 200 1'
```

- directory: a folder that both sides see. The container has it as /exchange.
"
Class {
	#name : 'KafkaJavaPrograms',
	#superclass : 'TCContainerResource',
	#instVars : [
		'directory'
	],
	#category : 'Kafka-Broker-Checks-Clients',
	#package : 'Kafka-Broker-Checks',
	#tag : 'Clients'
}

{ #category : 'operations' }
KafkaJavaPrograms >> containerBeside: aKafkaTestBroker [
	"A running container for the programs that talk to a broker. It has them as /checks/kafkacheck.jar, and the libraries of the broker."

	| result |
	self run: 'cp /checks/target/kafkacheck.jar /exchange' in: self container.
	result := aKafkaTestBroker containerBeside: aKafkaTestBroker class image.
	^ result
		  copyFile: (self fileNamed: 'kafkacheck.jar') to: '/checks/kafkacheck.jar';
		  start;
		  yourself
]

{ #category : 'accessing' }
KafkaJavaPrograms >> fileNamed: aString [
	"In the folder that both sides see."

	^ directory / aString
]

{ #category : 'instance creation' }
KafkaJavaPrograms >> newContainer [

	directory := FileLocator temp asFileReference / ('kafka-exchange-' , UUID new asString36).
	directory ensureCreateDirectory.
	^ (TCContainer image: 'maven:3.9.16-eclipse-temurin-21@sha256:99e61abcff91a9b1333463bd8451fb18495d6eba9250ac66a338b518f8278320')
		  entrypoint: #( 'sleep' 'infinity' );
		  command: #(  );
		  copyFile: (KafkaRepository fileAt: #( 'checks' 'java' 'pom.xml' )) to: '/checks/pom.xml';
		  copyFile: (KafkaRepository fileAt: #( 'checks' 'java' 'src' )) to: '/checks/src';
		  mount: directory at: '/exchange';
		  yourself
]

{ #category : 'running' }
KafkaJavaPrograms >> prepareContainer: aContainer [

	self run: 'mvn -q -B -f /checks/pom.xml package' in: aContainer
]

{ #category : 'operations' }
KafkaJavaPrograms >> run: aString [
	"The name of a program and its arguments. Answer what it prints. A program that finds something wrong is an error."

	^ self run: 'java -cp "/checks/target/kafkacheck.jar:/checks/target/lib/*" kafkacheck.Main ' , aString in: self container
]

{ #category : 'private' }
KafkaJavaPrograms >> run: aString in: aContainer [

	| result |
	result := aContainer run: aString.
	result isSuccess ifFalse: [
			^ self error: ('{1} ended with {2}: {3}{4}' format: {
						   aString.
						   result exitCode.
						   (result output truncateTo: 2000).
						   (result errorOutput truncateTo: 2000) }) ].
	^ result output
]

{ #category : 'running' }
KafkaJavaPrograms >> tearDown [

	directory ifNotNil: [ :folder | folder ensureDeleteAll ].
	super tearDown
]
