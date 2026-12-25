"
I pack the records with Zstandard. I call the C library libzstd through LibZstd, from https://github.com/Gabriel-Darbord/pharo-zstd. The C library has to be on the computer.

```
(KafkaCodec named: 'zstd') pack: #[ 1 1 1 1 1 1 1 1 ]
```

The packed data does not always say how large it will be, and when it does, it can be wrong. I give the library a place for some bytes, and a place twice as large when that was too small, up to the maximum.
"
Class {
	#name : 'KafkaZstandardCodec',
	#superclass : 'KafkaCodec',
	#category : 'Kafka-Zstandard',
	#package : 'Kafka-Zstandard'
}

{ #category : 'accessing' }
KafkaZstandardCodec class >> codecName [

	^ 'zstd'
]

{ #category : 'accessing' }
KafkaZstandardCodec class >> number [

	^ 4
]

{ #category : 'private' }
KafkaZstandardCodec >> isTooSmall: aResult [
	"libzstd answers its errors as negative numbers in the type of a size. Number 70 is ZSTD_error_dstSize_tooSmall, which its header promises to keep."

	^ aResult + 70 = (1 bitShift: Smalltalk vm wordSize * 8)
]

{ #category : 'private' }
KafkaZstandardCodec >> library [

	^ LibZstd uniqueInstance
]

{ #category : 'packing' }
KafkaZstandardCodec >> pack: aByteArray [

	^ self library compressBytes: aByteArray atLevel: 3
]

{ #category : 'packing' }
KafkaZstandardCodec >> unpack: aByteArray from: start to: stop maximumSize: anInteger [

	| packed size target result |
	packed := aByteArray copyFrom: start to: stop.
	size := packed size * 4 max: 4096.
	[
		size := size min: anInteger.
		target := ByteArray new: size.
		result := self library
			          decompress: packed
			          size: packed size
			          into: target
			          capacity: size.
		(self isTooSmall: result) and: [ size < anInteger ] ] whileTrue: [ size := size * 2 ].
	(self isTooSmall: result) ifTrue: [ KafkaUnpackedBytes signalMoreThan: anInteger ].
	(self library isError: result) ifTrue: [
		KafkaDamagedData signal: 'The records are not packed with Zstandard, or they are damaged' ].
	^ result = size
		  ifTrue: [ target ]
		  ifFalse: [ target first: result ]
]
