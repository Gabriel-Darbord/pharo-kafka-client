"
I tell what becomes of one record that a producer sends.

```
delivery := producer send: 'hello' to: 'greetings'.
delivery offset
```

#offset and #wait wait until the broker has confirmed the record, and signal the error when it never will. To wait for each record before the next one is sent is slow, because each batch then has one record. Send many, then ask KafkaProducer>>#flush once.
"
Class {
	#name : 'KafkaDelivery',
	#superclass : 'Object',
	#instVars : [
		'batch',
		'place'
	],
	#category : 'Kafka-Producer',
	#package : 'Kafka',
	#tag : 'Producer'
}

{ #category : 'instance creation' }
KafkaDelivery class >> batch: aKafkaProducerBatch place: anInteger [

	^ self new
		  setBatch: aKafkaProducerBatch place: anInteger;
		  yourself
]

{ #category : 'accessing' }
KafkaDelivery >> error [
	"nil when there is none, or none yet."

	^ batch promise error
]

{ #category : 'testing' }
KafkaDelivery >> isDone [

	^ batch promise isDone
]

{ #category : 'testing' }
KafkaDelivery >> isFailed [

	^ batch promise isFailed
]

{ #category : 'accessing' }
KafkaDelivery >> offset [
	"Waits. Answers nil when the broker does not tell it: with 'acks 0', and for a batch that it had for a long time already."

	^ self offsetFrom: batch promise wait
]

{ #category : 'private' }
KafkaDelivery >> offsetFrom: baseOffset [

	^ baseOffset < 0 ifFalse: [ baseOffset + place ]
]

{ #category : 'accessing' }
KafkaDelivery >> partition [

	^ batch partition
]

{ #category : 'printing' }
KafkaDelivery >> printOn: aStream [

	| promise |
	promise := batch promise.
	aStream
		nextPutAll: 'record for ';
		nextPutAll: self topic;
		nextPut: $-;
		print: self partition;
		nextPutAll: ', '.
	promise isDone ifFalse: [ ^ aStream nextPutAll: 'on its way' ].
	promise isFailed ifTrue: [
			^ aStream
				  nextPutAll: 'not written: ';
				  nextPutAll: promise error messageText ].
	aStream nextPutAll: 'written'.
	(self offsetFrom: promise value) ifNotNil: [ :offset |
			aStream
				nextPutAll: ' at ';
				print: offset ]
]

{ #category : 'initialization' }
KafkaDelivery >> setBatch: aKafkaProducerBatch place: anInteger [

	batch := aKafkaProducerBatch.
	place := anInteger
]

{ #category : 'accessing' }
KafkaDelivery >> topic [

	^ batch topic
]

{ #category : 'waiting' }
KafkaDelivery >> wait [
	"Until the broker has confirmed the record. Signals the error when it never will."

	batch promise wait
]

{ #category : 'waiting' }
KafkaDelivery >> wait: aDuration [
	"The same, and signals KafkaTimeout when nothing is known after this time."

	batch promise wait: aDuration
]

{ #category : 'waiting' }
KafkaDelivery >> whenDone: aBlock [
	"The block runs in a process of its own with me, when the record is confirmed or lost."

	batch promise whenDone: [ [ aBlock value: self ] fork ]
]
