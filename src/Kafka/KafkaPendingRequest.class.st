"
I am a request that a broker has not answered yet. A KafkaConnection has one of me for each.

```
connection send: KafkaMetadataRequest new. ""keeps one of me until the answer comes""
```

- correlationId: the number that the answer repeats;
- deadline: when the broker is late, in milliseconds of the clock.
"
Class {
	#name : 'KafkaPendingRequest',
	#superclass : 'Object',
	#instVars : [
		'correlationId',
		'responseClass',
		'version',
		'deadline',
		'promise'
	],
	#category : 'Kafka-Connections',
	#package : 'Kafka',
	#tag : 'Connections'
}

{ #category : 'instance creation' }
KafkaPendingRequest class >> id: anInteger request: aRequestClass version: version within: aDuration [

	^ self new
		  setId: anInteger
		  request: aRequestClass
		  version: version
		  within: aDuration
]

{ #category : 'answering' }
KafkaPendingRequest >> answer: aByteArray [
	"Signals an error when the bytes are not my answer. Then nothing that comes after them can be trusted."

	| reader header |
	reader := KafkaReader on: aByteArray.
	header := KafkaResponseHeader readAllFrom: reader version: self headerVersion.
	header correlationId = correlationId ifFalse: [
			KafkaDamagedData signal: ('The answer has the number {1}, and {2} was expected' format: {
						 header correlationId.
						 correlationId }) ].
	promise value: (responseClass readAllFrom: reader version: (self versionOf: reader))
]

{ #category : 'private' }
KafkaPendingRequest >> headerVersion [
	"The answer about versions has the old header always, for a client that does not know yet what the broker speaks."

	^ (responseClass ~= KafkaApiVersionsResponse and: [ responseClass isFlexible: version ])
		  ifTrue: [ 1 ]
		  ifFalse: [ 0 ]
]

{ #category : 'testing' }
KafkaPendingRequest >> isLate [

	^ Time millisecondClockValue > deadline
]

{ #category : 'accessing' }
KafkaPendingRequest >> promise [

	^ promise
]

{ #category : 'accessing' }
KafkaPendingRequest >> responseClass [

	^ responseClass
]

{ #category : 'initialization' }
KafkaPendingRequest >> setId: anInteger request: aRequestClass version: aVersion within: aDuration [

	correlationId := anInteger.
	responseClass := aRequestClass responseClass.
	version := aVersion.
	deadline := Time millisecondClockValue + aDuration asMilliSeconds.
	promise := KafkaPromise new
]

{ #category : 'private' }
KafkaPendingRequest >> versionOf: aReader [
	"A broker that does not know our version of the question about versions answers in the first one. Its error 35 comes first in the answer."

	(responseClass = KafkaApiVersionsResponse and: [
		 (KafkaReader on: aReader bytes from: aReader position to: aReader bytes size) int16 = 35 ]) ifTrue: [ ^ 0 ].
	^ version
]
