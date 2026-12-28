Class {
	#name : 'KafkaOptionalCodecTest',
	#superclass : 'TestCase',
	#category : 'Kafka-Compression-Tests',
	#package : 'Kafka-Compression-Tests'
}

{ #category : 'private' }
KafkaOptionalCodecTest >> codecNames [

	^ #( 'zstd' 'lz4' 'snappy' )
]

{ #category : 'private' }
KafkaOptionalCodecTest >> readAfterWriting: bytes with: codecName [

	| writer |
	writer := KafkaRecordBatchWriter new.
	writer codec: (KafkaCodec named: codecName).
	writer
		key: nil
		value: bytes
		headers: #(  )
		timestamp: 0;
		finish.
	^ (KafkaRecordBatch allIn: writer bytes) first records first value
]

{ #category : 'private' }
KafkaOptionalCodecTest >> snappyBlockOf: bytes [
	"As the clients send it that have no frame."

	| output |
	output := CompressionOutput new.
	(SnappyBlockWriter on: output) write: bytes from: 1 to: bytes size.
	^ output contents
]

{ #category : 'private' }
KafkaOptionalCodecTest >> snappyFrameOf: blocks [
	"Each block is given with the size that the frame says."

	| writer |
	writer := KafkaWriter new.
	writer putBytes: #[ 130 83 78 65 80 80 89 0 0 0 0 1 0 0 0 1 ].
	blocks do: [ :each |
			writer
				int32: each key;
				putBytes: each value ].
	^ writer contents
]

{ #category : 'tests' }
KafkaOptionalCodecTest >> testBatchesOfTheJavaClient [

	| exchange |
	exchange := KafkaRecordExchange new.
	#( 'records-lz4-zstd.jsonl' 'records-snappy.jsonl' ) do: [ :name |
			exchange check: (KafkaRepository fileAt: {
						 'checks'.
						 'samples'.
						 name }) ].
	self assertEmpty: exchange problems.
	self assert: exchange lines equals: 36
]

{ #category : 'tests' }
KafkaOptionalCodecTest >> testDamage [

	self codecNames do: [ :name |
			| codec packed |
			codec := KafkaCodec named: name.
			packed := codec pack: (1 to: 200) asByteArray.
			self
				should: [
						codec
							readerOn: packed
							from: 1
							to: packed size // 2
							maximumSize: 1000 ]
				raise: KafkaDamagedData.
			self
				should: [
						codec
							readerOn: (packed copy
									 at: 2 put: 1;
									 yourself)
							from: 1
							to: packed size
							maximumSize: 1000 ]
				raise: KafkaDamagedData ]
]

{ #category : 'tests' }
KafkaOptionalCodecTest >> testLengthsOfLZ4 [
	"A length of 15 and some times 255 ends with a byte 0, and the last bytes of a block are never part of a match."

	| codec |
	codec := KafkaCodec named: 'lz4'.
	1 to: 1200 do: [ :size |
			| bytes packed |
			bytes := ByteArray new: size withAll: 3.
			packed := codec pack: bytes.
			self
				assert: (codec
						 unpack: packed
						 from: 1
						 to: packed size
						 maximumSize: 2000)
				equals: bytes.
			"The frame ends with four bytes 0."
			size > 40 ifTrue: [ self assert: (packed copyFrom: packed size - 8 to: packed size - 4) equals: (ByteArray new: 5 withAll: 3) ] ]
]

{ #category : 'tests' }
KafkaOptionalCodecTest >> testReadsWhatItWrites [

	| random |
	random := KafkaRandomValues seed: 3.
	self codecNames do: [ :name |
			{
				#[  ].
				#[ 1 ].
				(ByteArray new: 200000 withAll: 6).
				(random bytes: 70000).
				((random bytes: 300) , (ByteArray new: 300)) } do: [ :bytes |
				self assert: (self readAfterWriting: bytes with: name) equals: bytes ] ]
]

{ #category : 'tests' }
KafkaOptionalCodecTest >> testSmallPacketWithMuchInside [

	self codecNames do: [ :name |
			| codec packed |
			codec := KafkaCodec named: name.
			packed := codec pack: (ByteArray new: 1000000).
			self
				should: [
						codec
							unpack: packed
							from: 1
							to: packed size
							maximumSize: 100000 ]
				raise: KafkaDamagedData
				whoseDescriptionIncludes: 'more than 100000 bytes'
				description: 'The limit is named' ]
]

{ #category : 'tests' }
KafkaOptionalCodecTest >> testSnappyFrame [
	"The bytes that the Java client writes: a header, then the size of a block and the block."

	self
		assert: ((KafkaCodec named: 'snappy') pack: #[ 7 7 7 7 7 7 7 7 7 7 ])
		equals: (self snappyFrameOf: { (5 -> #[ 10 0 7 21 1 ]) }).
	"32 KB go in each block."
	self
		assert: ((KafkaCodec named: 'snappy') pack: (ByteArray new: 40000))
		equals: (self snappyFrameOf: (#( 32768 7232 ) collect: [ :size |
						  | block |
						  block := self snappyBlockOf: (ByteArray new: size).
						  block size -> block ]))
]

{ #category : 'tests' }
KafkaOptionalCodecTest >> testSnappyFramesThatFollowEachOther [
	"The library of the Java client reads the header again wherever a block can begin."

	| packed |
	packed := (KafkaCodec named: 'snappy') pack: #[ 1 2 3 ].
	self assert: (self unpackSnappy: packed , packed) equals: #[ 1 2 3 1 2 3 ]
]

{ #category : 'tests' }
KafkaOptionalCodecTest >> testSnappyTakesNoMemoryForWrongSizes [
	"The data is long enough for the size that its block says, but the user allows less. The virtual machine counts the bytes that it gives out."

	| packed before |
	packed := #[ 128 128 128 25 ] , (ByteArray new: 1000000). "52,428,800 bytes"
	before := Smalltalk vm parameterAt: 34.
	self
		should: [
				(KafkaCodec named: 'snappy')
					unpack: packed
					from: 1
					to: packed size
					maximumSize: 1000000 ]
		raise: KafkaDamagedData
		whoseDescriptionIncludes: 'more than 1000000 bytes'
		description: 'The limit is named'.
	self assert: (Smalltalk vm parameterAt: 34) - before < 10000000
]

{ #category : 'tests' }
KafkaOptionalCodecTest >> testSnappyWithWrongSizes [

	| block |
	block := self snappyBlockOf: #[ 1 2 3 ].
	{
		(self snappyFrameOf: { (block size + 1 -> block) }).
		(self snappyFrameOf: { (block size - 1 -> block) }).
		(self snappyFrameOf: { (16r7FFFFFFF -> block) }).
		(self snappyFrameOf: { (-1 -> block) }).
		(self snappyFrameOf: { (0 -> #[  ]) }).
		"The block says more or less than it has."
		(self snappyFrameOf: { (5 -> #[ 4 8 1 2 3 ]) }).
		(self snappyFrameOf: { (5 -> #[ 2 8 1 2 3 ]) }).
		#[ 4 8 1 2 3 ].
		#[ 255 255 255 255 15 8 1 2 3 ].
		#[ 255 255 255 255 255 15 8 1 2 3 ] } do: [ :packed |
			self
				should: [
						(KafkaCodec named: 'snappy')
							readerOn: packed
							from: 1
							to: packed size
							maximumSize: 100000 ]
				raise: KafkaDamagedData ]
	"The frame says more or less than there is."
]

{ #category : 'tests' }
KafkaOptionalCodecTest >> testSnappyWithoutFrame [

	{
		#[ 1 ].
		(ByteArray new: 90000 withAll: 6).
		((KafkaRandomValues seed: 5) bytes: 70000) } do: [ :bytes |
		self assert: (self unpackSnappy: (self snappyBlockOf: bytes)) equals: bytes ]
]

{ #category : 'private' }
KafkaOptionalCodecTest >> unpackSnappy: bytes [
	"It is in the middle of other bytes, as in an answer of the broker."

	^ (KafkaCodec named: 'snappy')
		  unpack: #[ 9 9 9 ] , bytes , #[ 9 9 ]
		  from: 4
		  to: bytes size + 3
		  maximumSize: 100000
]
