"
I pack the records with Snappy, in pure Pharo, through https://github.com/Gabriel-Darbord/pharo-compression.

```
(KafkaCodec named: 'snappy') pack: #[ 1 1 1 1 1 1 1 1 ]
```

That library knows the blocks of Snappy. The Java client puts them in a frame that comes from its own library, snappy-java, and is not the framing format of Snappy. I write this frame:

- a header of 16 bytes: 8 bytes that say what it is, a version, and the oldest version that can read it;
- then for each 32 KB of the records the size of a block, in four bytes, and this block.

Other clients, such as librdkafka, send one block without a frame. I read both. The header can also come again between two blocks, because snappy-java lets frames follow each other.
"
Class {
	#name : 'KafkaSnappyCodec',
	#superclass : 'KafkaCodec',
	#category : 'Kafka-Snappy',
	#package : 'Kafka-Snappy'
}

{ #category : 'accessing' }
KafkaSnappyCodec class >> codecName [

	^ 'snappy'
]

{ #category : 'accessing' }
KafkaSnappyCodec class >> number [

	^ 2
]

{ #category : 'accessing' }
KafkaSnappyCodec >> blockSize [
	"How many bytes of the records go in one block, as in the Java client."

	^ 32768
]

{ #category : 'accessing' }
KafkaSnappyCodec >> headerSize [
	"The magic bytes and two versions."

	^ self magic size + 8
]

{ #category : 'testing' }
KafkaSnappyCodec >> isHeaderIn: aByteArray from: start to: stop [
	"No size of a block looks like this, because it would be negative."

	| magic |
	magic := self magic.
	^ stop - start + 1 >= self headerSize and: [
		  (1 to: magic size) allSatisfy: [ :each | (aByteArray at: start + each - 1) = (magic at: each) ] ]
]

{ #category : 'accessing' }
KafkaSnappyCodec >> magic [
	"The first bytes of a frame."

	^ #[ 16r82 16r53 16r4E 16r41 16r50 16r50 16r59 0 ]
]

{ #category : 'packing' }
KafkaSnappyCodec >> pack: aByteArray [

	| writer output blocks |
	writer := KafkaWriter new.
	writer
		putBytes: self magic;
		int32: 1;
		int32: 1.
	output := CompressionOutput new.
	blocks := SnappyBlockWriter on: output.
	1 to: aByteArray size by: self blockSize do: [ :start |
			output size: 0.
			blocks write: aByteArray from: start to: (start + self blockSize - 1 min: aByteArray size).
			writer int32: output size.
			writer putBytes: output buffer from: 1 to: output size ].
	^ writer contents
]

{ #category : 'packing' }
KafkaSnappyCodec >> unpack: aByteArray from: start to: stop maximumSize: anInteger [

	| unpacked reader |
	unpacked := KafkaUnpackedBytes atMost: anInteger.
	(self isHeaderIn: aByteArray from: start to: stop) ifFalse: [
			self
				unpackBlockIn: aByteArray
				from: start
				to: stop
				into: unpacked.
			^ unpacked contents ].
	reader := KafkaReader on: aByteArray from: start to: stop.
	[ reader atEnd ] whileFalse: [
			(self isHeaderIn: aByteArray from: reader position to: stop)
				ifTrue: [ reader skip: self headerSize ]
				ifFalse: [
						| size first |
						size := reader int32.
						first := reader skip: size.
						self
							unpackBlockIn: aByteArray
							from: first
							to: first + size - 1
							into: unpacked ] ].
	^ unpacked contents
]

{ #category : 'private' }
KafkaSnappyCodec >> unpackBlockIn: aByteArray from: start to: stop into: aKafkaUnpackedBytes [
	"A block begins with the size that it has when it is unpacked. The memory is taken only after this size is checked."

	| input reader size |
	input := (CompressionInput onBytes: aByteArray)
		         index: start - 1;
		         yourself.
	reader := SnappyBlockReader on: input.
	size := reader readSizeBefore: stop.
	aKafkaUnpackedBytes checkRoomFor: size.
	aKafkaUnpackedBytes next: size putAll: (reader read: size before: stop) startingAt: 1
]
