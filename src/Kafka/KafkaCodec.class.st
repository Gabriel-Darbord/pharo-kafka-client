"
I pack the records of a batch. Each subclass is one compression that Apache Kafka knows.

```
(KafkaCodec named: 'gzip') pack: #[ 1 1 1 1 1 1 1 1 ]
```

A subclass gives its #codecName and its #number on the class side, and #pack: and #unpack:from:to:maximumSize: on the instance side. The classes for 'snappy', 'lz4' and 'zstd' are in packages of their own, because they need a library.
"
Class {
	#name : 'KafkaCodec',
	#superclass : 'Object',
	#category : 'Kafka-Records',
	#package : 'Kafka',
	#tag : 'Records'
}

{ #category : 'accessing' }
KafkaCodec class >> codecName [
	"As in the property compression.type of Apache Kafka."

	^ self subclassResponsibility
]

{ #category : 'private' }
KafkaCodec class >> codecs [

	^ self allSubclasses
]

{ #category : 'private' }
KafkaCodec class >> groups [
	"What to load for the compressions that need a library."

	^ {
		  ('lz4' -> 'LZ4').
		  ('snappy' -> 'Snappy').
		  ('zstd' -> 'Zstandard') } asDictionary
]

{ #category : 'instance creation' }
KafkaCodec class >> named: aString [
	"'none', 'gzip', 'snappy', 'lz4' or 'zstd'."

	^ self codecs
		  detect: [ :each | each codecName = aString ]
		  ifFound: [ :class | class new ]
		  ifNone: [ self signalMissing: aString ]
]

{ #category : 'private' }
KafkaCodec class >> names [
	"The place is the number in the header of a batch, plus one."

	^ #( 'none' 'gzip' 'snappy' 'lz4' 'zstd' )
]

{ #category : 'accessing' }
KafkaCodec class >> number [
	"As in the header of a batch."

	^ self subclassResponsibility
]

{ #category : 'instance creation' }
KafkaCodec class >> numbered: anInteger [

	^ self codecs
		  detect: [ :each | each number = anInteger ]
		  ifFound: [ :class | class new ]
		  ifNone: [ self signalMissing: (self names at: anInteger + 1 ifAbsent: [ 'number ' , anInteger printString ]) ]
]

{ #category : 'private' }
KafkaCodec class >> signalMissing: aString [

	KafkaNotSupported signal: (self groups
			 at: aString
			 ifPresent: [ :group |
					 'The compression {1} is not loaded. It is in the group {2} of BaselineOfKafka' format: {
							 aString.
							 group } ]
			 ifAbsent: [ 'The compression {1} is not supported' format: { aString } ])
]

{ #category : 'comparing' }
KafkaCodec >> number [

	^ self class number
]

{ #category : 'packing' }
KafkaCodec >> pack: aByteArray [

	^ self subclassResponsibility
]

{ #category : 'printing' }
KafkaCodec >> printOn: aStream [

	super printOn: aStream.
	aStream
		nextPut: $(;
		nextPutAll: self class codecName;
		nextPut: $)
]

{ #category : 'packing' }
KafkaCodec >> readerOn: aByteArray from: start to: stop maximumSize: anInteger [
	"A reader for what is packed there. Whatever a library signals for damaged data becomes an error of mine."

	^ [
		  KafkaReader on: (self
				   unpack: aByteArray
				   from: start
				   to: stop
				   maximumSize: anInteger) ]
		  on: Error - KafkaError
		  do: [ :error |
				  KafkaDamagedData signal: ('What is packed with {1} is damaged: {2}' format: {
							   self class codecName.
							   error class name }) ]
]

{ #category : 'packing' }
KafkaCodec >> unpack: aByteArray from: start to: stop maximumSize: anInteger [
	"Answers bytes. Signals an error instead of making more than the maximum."

	^ self subclassResponsibility
]
