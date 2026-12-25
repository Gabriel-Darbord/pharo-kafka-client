Class {
	#name : 'KafkaChecksumTest',
	#superclass : 'TestCase',
	#category : 'Kafka-Tests-Records',
	#package : 'Kafka-Tests',
	#tag : 'Records'
}

{ #category : 'tests' }
KafkaChecksumTest >> testCheckValue [
	"The one that the lists of CRC algorithms give."

	self assert: (KafkaChecksum of: '123456789' asByteArray) equals: 16rE3069283
]

{ #category : 'tests' }
KafkaChecksumTest >> testPartInTheMiddle [
	"Each length from 0 to 40, at a place that is not a multiple of eight."

	| bytes |
	bytes := (1 to: 50) asByteArray.
	0 to: 40 do: [ :size |
		self assert: (KafkaChecksum of: bytes from: 4 to: 3 + size) equals: (KafkaChecksum of: (bytes copyFrom: 4 to: 3 + size)) ]
]

{ #category : 'tests' }
KafkaChecksumTest >> testValuesOfTheRFC [
	"Appendix B.4 of RFC 3720."

	self assert: (KafkaChecksum of: (ByteArray new: 32)) equals: 16r8A9136AA.
	self assert: (KafkaChecksum of: (ByteArray new: 32 withAll: 255)) equals: 16r62A8AB43.
	self assert: (KafkaChecksum of: (0 to: 31) asByteArray) equals: 16r46DD794E
]
