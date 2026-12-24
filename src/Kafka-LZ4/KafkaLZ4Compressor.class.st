"
I correct three things of my superclass, as it is at the commit that BaselineOfKafka loads. Without them, the reader of the Java client refuses some blocks.

```
KafkaLZ4Compressor new compress: bytes
```

- The last match of a block begins at least 12 bytes before the end, and the last 5 bytes are never part of a match.
- A length of 15, or of 15 and some times 255, ends with a byte 0.
- A block that does not become smaller is written as it is.

The rules are in https://github.com/lz4/lz4/blob/dev/doc/lz4_Block_format.md and in lz4_Frame_format.md, next to it.
"
Class {
	#name : 'KafkaLZ4Compressor',
	#superclass : 'LZ4Compressor',
	#category : 'Kafka-LZ4',
	#package : 'Kafka-LZ4'
}

{ #category : 'private' }
KafkaLZ4Compressor >> compressDataBlock: bytes to: stream [
	"A block that does not become smaller is written as it is, with the highest bit of its size set. A packed block may not have more than the maximum size."

	| size |
	bytes size < 13 ifTrue: [ ^ super compressDataBlock: bytes to: stream ].
	self compressBlockInternal: bytes.
	size := ByteArray new: 4.
	destination position < bytes size ifTrue: [
			size unsignedLongAt: 1 put: destination position bigEndian: false.
			^ stream
				  nextPutAll: size;
				  next: destination position putAll: destination originalContents startingAt: 1 ].
	size unsignedLongAt: 1 put: bytes size + 16r80000000 bigEndian: false.
	stream
		nextPutAll: size;
		nextPutAll: bytes
]

{ #category : 'private' }
KafkaLZ4Compressor >> matchLengthAt: offset [
	"Fewer than 4 is no match."

	source size - sourceIndex + 1 < 12 ifTrue: [ ^ 0 ].
	^ (super matchLengthAt: offset) min: source size - 5 - sourceIndex + 1
]

{ #category : 'private' }
KafkaLZ4Compressor >> writeLength: length [
	"15 is in the token already. Bytes of 255 follow, and the first byte below 255 ends them. It can be 0, and must be there."

	| rest |
	length < 15 ifTrue: [ ^ self ].
	rest := length - 15.
	[ rest >= 255 ] whileTrue: [
			destination nextPut: 255.
			rest := rest - 255 ].
	destination nextPut: rest
]
