"
I am one of the errors that a broker can answer.

```
(KafkaErrorCode at: 3) name. ""=> 'UNKNOWN_TOPIC_OR_PARTITION'""
(KafkaErrorCode named: 'NOT_LEADER_OR_FOLLOWER') isMetadataStale ""=> true""
```

- isRetriable: whether the same request can succeed later;
- isMetadataStale: whether the client must first ask again where the partitions are.
"
Class {
	#name : 'KafkaErrorCode',
	#superclass : 'Object',
	#instVars : [
		'code',
		'name',
		'message',
		'isRetriable',
		'isMetadataStale'
	],
	#classInstVars : [
		'table'
	],
	#category : 'Kafka-Errors',
	#package : 'Kafka',
	#tag : 'Errors'
}

{ #category : 'accessing' }
KafkaErrorCode class >> at: anInteger [
	"A newer broker can have errors that are not in the table."

	^ self table at: anInteger ifAbsent: [
			  self new setRow: {
					  anInteger.
					  ('UNKNOWN_ERROR_' , anInteger printString).
					  'The broker answered an error that this client does not know'.
					  false.
					  false } ]
]

{ #category : 'accessing' }
KafkaErrorCode class >> named: aString [

	^ self table detect: [ :each | each name = aString ]
]

{ #category : 'private' }
KafkaErrorCode class >> table [

	^ table ifNil: [ table := KafkaErrorTable rows collect: [ :row | row first -> (self new setRow: row) ] as: Dictionary ]
]

{ #category : 'accessing' }
KafkaErrorCode >> code [

	^ code
]

{ #category : 'testing' }
KafkaErrorCode >> isMetadataStale [

	^ isMetadataStale
]

{ #category : 'testing' }
KafkaErrorCode >> isRetriable [

	^ isRetriable
]

{ #category : 'accessing' }
KafkaErrorCode >> message [

	^ message
]

{ #category : 'accessing' }
KafkaErrorCode >> name [

	^ name
]

{ #category : 'printing' }
KafkaErrorCode >> printOn: aStream [

	aStream
		print: code;
		space;
		nextPutAll: name
]

{ #category : 'initialization' }
KafkaErrorCode >> setRow: anArray [

	code := anArray first.
	name := anArray second.
	message := anArray third.
	isRetriable := anArray fourth.
	isMetadataStale := anArray fifth
]
