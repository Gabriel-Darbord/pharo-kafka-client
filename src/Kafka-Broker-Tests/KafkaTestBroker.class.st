"
I am one real broker of Apache Kafka in a container, for all the tests of a run. The script checks/broker/start.sh starts it, and says which listeners it has.

```
broker := KafkaTestBroker current.
KafkaProducer on: broker address.
broker run: 'kafka-topics.sh --bootstrap-server localhost:9092 --list'
```

The broker tells its clients the ports of this computer, so they must be known before it starts: the container waits for a file with them, and I write it.

The tools of Java that are in the container are the other side of many tests.
"
Class {
	#name : 'KafkaTestBroker',
	#superclass : 'TCContainerResource',
	#category : 'Kafka-Broker-Tests-Brokers',
	#package : 'Kafka-Broker-Tests',
	#tag : 'Brokers'
}

{ #category : 'accessing' }
KafkaTestBroker class >> image [
	"The version is in the tag, the digest says which build of it."

	^ 'apache/kafka:4.4.0@sha256:833b867a9585a141da455dc2b57431c65cbccb27f11c91f694444cca9f777e0f'
]

{ #category : 'testing' }
KafkaTestBroker class >> lastsWholeRun [

	^ true
]

{ #category : 'accessing' }
KafkaTestBroker >> address [
	"Of the listener without security."

	^ self addressOf: 'CLIENT'
]

{ #category : 'accessing' }
KafkaTestBroker >> addressOf: aListener [
	"CLIENT, TLS, MUTUAL, PASSWORD or SECRET, as in the script."

	^ self container addressFor: (self listeners at: aListener)
]

{ #category : 'private' }
KafkaTestBroker >> brokers [
	"How many brokers the script starts."

	^ 1
]

{ #category : 'operations' }
KafkaTestBroker >> containerBeside: anImage [
	"A container that is not started yet. It reaches me as my own tools do, and waits for commands."

	^ (TCContainer image: anImage)
		  entrypoint: #( 'sleep' 'infinity' );
		  command: #(  );
		  customize: [ :request | (request at: 'HostConfig') at: 'NetworkMode' put: 'container:' , self container id ];
		  yourself
]

{ #category : 'accessing' }
KafkaTestBroker >> innerAddress [
	"For the tools that run in the container."

	^ 'localhost:9092'
]

{ #category : 'operations' }
KafkaTestBroker >> linesOf: aString [
	"The lines that a command writes in the container."

	^ (self run: aString) lines
]

{ #category : 'accessing' }
KafkaTestBroker >> listeners [

	^ {
		  ('CLIENT' -> 19092).
		  ('TLS' -> 19093).
		  ('MUTUAL' -> 19094).
		  ('PASSWORD' -> 19095).
		  ('SECRET' -> 19096) } asOrderedDictionary
]

{ #category : 'instance creation' }
KafkaTestBroker >> newContainer [

	| new |
	new := (TCContainer image: self class image)
		       copy: (KafkaRepository fileAt: {
						        'checks'.
						        'broker'.
						        self script }) contents
		       to: '/tmp/start.sh' mode: 8r755;
		       entrypoint: #( '/tmp/start.sh' );
		       command: #(  );
		       exposePort: 8081;
		       waitForLog: 'Waiting for the ports';
		       yourself.
	self listeners do: [ :each | new exposePort: each ].
	^ new
]

{ #category : 'running' }
KafkaTestBroker >> prepareContainer: aContainer [

	| ports |
	ports := ' ' join: (self listeners associations collect: [ :each |
			          String streamContents: [ :stream | stream << each key << '_PORT=' << (aContainer portFor: each value) asString ] ]).
	aContainer run:
		(String streamContents: [ :stream | stream << 'echo ' << ports << ' > /tmp/ports.new && mv /tmp/ports.new /tmp/ports' ]).
	self waitUntil: [ (self startsIn: aContainer) >= self brokers ]
]

{ #category : 'accessing' }
KafkaTestBroker >> registryAddress [
	"Of the KafkaTestRegistry, when it runs: it has no ports of its own."

	^ self container addressFor: 8081
]

{ #category : 'operations' }
KafkaTestBroker >> restart [
	"Kill the broker without a warning, and wait until it is there again."

	self restartWith: 'KILL'
]

{ #category : 'operations' }
KafkaTestBroker >> restartWith: aSignal [
	"With TERM, the broker tells its clients and closes its files first. Answer when it is there again."

	| starts |
	starts := self startsIn: self container.
	self run: ('kill -{1} $(cat /tmp/broker.pid)' format: { aSignal }).
	self waitUntil: [ (self startsIn: self container) > starts ]
]

{ #category : 'operations' }
KafkaTestBroker >> run: aString [
	"What a command of the shell writes in the container. The tools of Apache Kafka are found by their name."

	| result |
	result := self container run: 'PATH=$PATH:/opt/kafka/bin; ' , aString.
	result isSuccess ifFalse: [
			^ self error: ('{1} ended with {2}: {3}' format: {
						   aString.
						   result exitCode.
						   result errorOutput }) ].
	^ result output
]

{ #category : 'accessing' }
KafkaTestBroker >> script [

	^ 'start.sh'
]

{ #category : 'private' }
KafkaTestBroker >> startsIn: aContainer [
	"How many times a broker has started."

	^ (aContainer log output allRangesOfSubstring: 'Kafka Server started') size
]

{ #category : 'private' }
KafkaTestBroker >> waitUntil: aBlock [

	| end |
	end := DateAndTime now + 2 minutes.
	[ aBlock value ] whileFalse: [
			DateAndTime now > end ifTrue: [ ^ self error: 'The broker does not start' ].
			100 milliSeconds wait ]
]
