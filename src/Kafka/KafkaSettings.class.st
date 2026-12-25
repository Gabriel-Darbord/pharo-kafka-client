"
I say how a client reaches its cluster. A producer, a consumer and an administration each have one of me. Change me before the first use.

```
producer := KafkaProducer on: 'localhost:9092, localhost:9093'.
producer settings
	clientId: 'shop';
	requestTimeout: 10 seconds
```

- brokers: some brokers of the cluster. One that answers is enough: it names the others;
- clientId: a name for the logs of the broker;
- requestTimeout: how long a broker has to answer one request;
- retryTimeout: how long a call may try again before it signals the error;
- firstRetryDelay, longestRetryDelay: the wait before a second attempt, doubled each time up to the longest;
- metadataAge: after this time the client asks again where the partitions are, also without an error;
- maximumResponseSize: a longer answer is refused before it is read;
- tls: what opens the connection with TLS, nil without it. See the package Kafka-TLS;
- authentication: who I am for the broker, nil when it does not ask.
"
Class {
	#name : 'KafkaSettings',
	#superclass : 'Object',
	#instVars : [
		'brokers',
		'clientId',
		'connectTimeout',
		'requestTimeout',
		'retryTimeout',
		'firstRetryDelay',
		'longestRetryDelay',
		'metadataAge',
		'maximumResponseSize',
		'tls',
		'authentication'
	],
	#category : 'Kafka-Connections',
	#package : 'Kafka',
	#tag : 'Connections'
}

{ #category : 'accessing' }
KafkaSettings >> authentication [
	"Who I am for the broker, nil when it does not ask."

	^ authentication
]

{ #category : 'accessing' }
KafkaSettings >> authentication: anObject [

	authentication := anObject
]

{ #category : 'accessing' }
KafkaSettings >> brokers [
	"Those that the user named."

	^ brokers
]

{ #category : 'accessing' }
KafkaSettings >> brokers: aString [
	"As in 'localhost:9092, localhost:9093'. One that answers is enough."

	brokers := KafkaBroker allFromString: aString.
	brokers ifEmpty: [ KafkaError signal: 'At least one broker is needed, as in localhost:9092' ]
]

{ #category : 'accessing' }
KafkaSettings >> clientId [
	"A name for the logs of the broker."

	^ clientId
]

{ #category : 'accessing' }
KafkaSettings >> clientId: anObject [

	clientId := anObject
]

{ #category : 'accessing' }
KafkaSettings >> connectTimeout [
	"A Duration: how long opening a connection may take."

	^ connectTimeout
]

{ #category : 'accessing' }
KafkaSettings >> connectTimeout: anObject [

	connectTimeout := anObject
]

{ #category : 'accessing' }
KafkaSettings >> firstRetryDelay [
	"A Duration: the wait before the second attempt."

	^ firstRetryDelay
]

{ #category : 'accessing' }
KafkaSettings >> firstRetryDelay: anObject [

	firstRetryDelay := anObject
]

{ #category : 'initialization' }
KafkaSettings >> initialize [

	super initialize.
	brokers := #(  ).
	clientId := 'pharo'.
	connectTimeout := 10 seconds.
	requestTimeout := 30 seconds.
	retryTimeout := 60 seconds.
	firstRetryDelay := 100 milliSeconds.
	longestRetryDelay := 1 second.
	metadataAge := 5 minutes.
	maximumResponseSize := 100 * 1024 * 1024
]

{ #category : 'accessing' }
KafkaSettings >> longestRetryDelay [
	"A Duration: each wait is twice the one before, up to this."

	^ longestRetryDelay
]

{ #category : 'accessing' }
KafkaSettings >> longestRetryDelay: anObject [

	longestRetryDelay := anObject
]

{ #category : 'accessing' }
KafkaSettings >> maximumResponseSize [
	"In bytes. A longer answer is refused before it is read."

	^ maximumResponseSize
]

{ #category : 'accessing' }
KafkaSettings >> maximumResponseSize: anObject [

	maximumResponseSize := anObject
]

{ #category : 'accessing' }
KafkaSettings >> metadataAge [
	"A Duration: after this time the client asks again where the partitions are."

	^ metadataAge
]

{ #category : 'accessing' }
KafkaSettings >> metadataAge: anObject [

	metadataAge := anObject
]

{ #category : 'connecting' }
KafkaSettings >> openTransportTo: aKafkaBroker [

	^ (tls ifNil: [ KafkaSocketTransport ]) connectTo: aKafkaBroker host port: aKafkaBroker port within: connectTimeout
]

{ #category : 'accessing' }
KafkaSettings >> requestTimeout [
	"A Duration: how long a broker has to answer one request."

	^ requestTimeout
]

{ #category : 'accessing' }
KafkaSettings >> requestTimeout: anObject [

	requestTimeout := anObject
]

{ #category : 'retrying' }
KafkaSettings >> retryDelayAfter: count [
	"Milliseconds to wait after so many failures. It differs a little each time, so that many clients do not come back at the same moment."

	| delay |
	delay := firstRetryDelay asMilliSeconds * (1 bitShift: (count - 1 min: 20)) min: longestRetryDelay asMilliSeconds.
	^ (delay * (80 + (SharedRandom globalGenerator nextInteger: 40)) / 100) rounded
]

{ #category : 'accessing' }
KafkaSettings >> retryTimeout [
	"A Duration: how long a call may try again before it signals the error."

	^ retryTimeout
]

{ #category : 'accessing' }
KafkaSettings >> retryTimeout: anObject [

	retryTimeout := anObject
]

{ #category : 'accessing' }
KafkaSettings >> tls [
	"What opens the connection with TLS, nil without it."

	^ tls
]

{ #category : 'accessing' }
KafkaSettings >> tls: anObject [

	tls := anObject
]

{ #category : 'security' }
KafkaSettings >> useTLS [
	"Protects every connection. Answers a KafkaTLS, which says whom to trust. It is in the package Kafka-TLS, which I do not need otherwise."

	^ tls := (self class environment
		          at: #KafkaTLS
		          ifAbsent: [ KafkaNotSupported signal: 'TLS needs the package Kafka-TLS. Load the group TLS of the baseline' ]) new
]
