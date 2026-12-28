"
I collect what a codec unpacks, and signal an error instead of taking more than a maximum. A small packet can hold very much.

```
unpacked := KafkaUnpackedBytes atMost: 1000.
unpacked next: 2 putAll: #[ 7 8 9 ] startingAt: 1.
unpacked contents ""=> #[7 8]""
```

I have the one message of a stream that the decompressors use.
"
Class {
	#name : 'KafkaUnpackedBytes',
	#superclass : 'Object',
	#instVars : [
		'stream',
		'maximumSize'
	],
	#category : 'Kafka-Records',
	#package : 'Kafka',
	#tag : 'Records'
}

{ #category : 'instance creation' }
KafkaUnpackedBytes class >> atMost: anInteger [

	^ self new
		  maximumSize: anInteger;
		  yourself
]

{ #category : 'signaling' }
KafkaUnpackedBytes class >> signalMoreThan: anInteger [

	KafkaDamagedData signal:
		('The records have more than {1} bytes when they are unpacked. See #maximumUnpackedSize:' format: { anInteger })
]

{ #category : 'writing' }
KafkaUnpackedBytes >> checkRoomFor: count [
	"For a format that says how much comes, before the memory for it is taken."

	stream position + count > maximumSize ifTrue: [ self class signalMoreThan: maximumSize ]
]

{ #category : 'accessing' }
KafkaUnpackedBytes >> contents [

	^ stream contents
]

{ #category : 'initialization' }
KafkaUnpackedBytes >> initialize [

	super initialize.
	stream := WriteStream on: (ByteArray new: 1024)
]

{ #category : 'initialization' }
KafkaUnpackedBytes >> maximumSize: anInteger [

	maximumSize := anInteger
]

{ #category : 'writing' }
KafkaUnpackedBytes >> next: count putAll: aByteArray startingAt: start [

	self checkRoomFor: count.
	stream next: count putAll: aByteArray startingAt: start
]
