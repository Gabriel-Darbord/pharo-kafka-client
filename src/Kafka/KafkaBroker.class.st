"
I am the place of one broker.

```
(KafkaBroker fromString: 'localhost:9092') port ""=> 9092""
```

- id: the number of the broker in its cluster, nil for an address that the user gave.
"
Class {
	#name : 'KafkaBroker',
	#superclass : 'Object',
	#instVars : [
		'id',
		'host',
		'port',
		'rack'
	],
	#category : 'Kafka-Connections',
	#package : 'Kafka',
	#tag : 'Connections'
}

{ #category : 'instance creation' }
KafkaBroker class >> allFromString: aString [
	"With commas between them."

	^ (aString splitOn: $,) reject: [ :each | each trimBoth isEmpty ] thenCollect: [ :each | self fromString: each ]
]

{ #category : 'instance creation' }
KafkaBroker class >> fromString: aString [
	"A host and a port. An IPv6 address is in brackets."

	| host port |
	host := aString trimBoth copyUpToLast: $:.
	port := aString trimBoth copyAfterLast: $:.
	(host isNotEmpty and: [ port isNotEmpty and: [ port isAllDigits ] ]) ifFalse: [
		KafkaError signal: ('A broker is a host and a port, as in localhost:9092, and this is not: {1}' format: { aString }) ].
	^ self id: nil host: host port: port asInteger
]

{ #category : 'instance creation' }
KafkaBroker class >> id: anIntegerOrNil host: aString port: anInteger [

	^ self
		  id: anIntegerOrNil
		  host: aString
		  port: anInteger
		  rack: nil
]

{ #category : 'instance creation' }
KafkaBroker class >> id: anIntegerOrNil host: aString port: anInteger rack: anotherString [

	^ self new
		  setId: anIntegerOrNil
		  host: aString
		  port: anInteger
		  rack: anotherString
]

{ #category : 'comparing' }
KafkaBroker >> = anObject [

	self == anObject ifTrue: [ ^ true ].
	self class = anObject class ifFalse: [ ^ false ].
	^ id = anObject id and: [ host = anObject host and: [ port = anObject port ] ]
]

{ #category : 'accessing' }
KafkaBroker >> address [

	^ '{1}:{2}' format: {
			  host.
			  port }
]

{ #category : 'comparing' }
KafkaBroker >> hash [

	^ (id hash bitXor: host hash) bitXor: port hash
]

{ #category : 'accessing' }
KafkaBroker >> host [

	^ host
]

{ #category : 'accessing' }
KafkaBroker >> id [

	^ id
]

{ #category : 'accessing' }
KafkaBroker >> port [

	^ port
]

{ #category : 'printing' }
KafkaBroker >> printOn: aStream [

	id ifNotNil: [
			aStream
				nextPutAll: 'broker ';
				print: id;
				nextPutAll: ' at ' ].
	aStream nextPutAll: self address
]

{ #category : 'accessing' }
KafkaBroker >> rack [

	^ rack
]

{ #category : 'initialization' }
KafkaBroker >> setId: anIntegerOrNil host: aString port: anInteger rack: anotherString [

	id := anIntegerOrNil.
	host := aString.
	port := anInteger.
	rack := anotherString
]
