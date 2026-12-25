Class {
	#name : 'KafkaOptionalCodecTest',
	#superclass : 'TestCase',
	#category : 'Kafka-Compression-Tests',
	#package : 'Kafka-Compression-Tests'
}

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

{ #category : 'tests' }
KafkaOptionalCodecTest >> testBatchesOfTheJavaClient [

	| exchange |
	exchange := KafkaRecordExchange new.
	exchange check: (KafkaRepository fileAt: #( 'checks' 'samples' 'records-lz4-zstd.jsonl' )).
	self assertEmpty: exchange problems.
	self assert: exchange lines equals: 24
]

{ #category : 'tests' }
KafkaOptionalCodecTest >> testDamage [

	#( 'zstd' 'lz4' ) do: [ :name |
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
	#( 'zstd' 'lz4' ) do: [ :name |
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

	#( 'zstd' 'lz4' ) do: [ :name |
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
