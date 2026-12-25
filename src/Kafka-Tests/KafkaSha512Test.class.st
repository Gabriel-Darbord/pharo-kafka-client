"
I check SHA-512 with the examples of FIPS 180-4, and with a size on each side of the end of a block. The sums come from the module hashlib of Python.
"
Class {
	#name : 'KafkaSha512Test',
	#superclass : 'TestCase',
	#category : 'Kafka-Tests-Security',
	#package : 'Kafka-Tests',
	#tag : 'Security'
}

{ #category : 'private' }
KafkaSha512Test >> sumOf: aByteArray [

	^ (KafkaSha512 hashMessage: aByteArray) hex
]

{ #category : 'tests' }
KafkaSha512Test >> testEndOfABlock [
	"The size of the message is written at the end of the last block. With 112 bytes and more it needs one block more."

	{
		(111
		 ->
		 'fa9121c7b32b9e01733d034cfc78cbf67f926c7ed83e82200ef86818196921760b4beff48404df811b953828274461673c68d04e297b0eb7b2b4d60fc6b566a2').
		(112
		 ->
		 'c01d080efd492776a1c43bd23dd99d0a2e626d481e16782e75d54c2503b5dc32bd05f0f1ba33e568b88fd2d970929b719ecbb152f58f130a407c8830604b70ca').
		(127
		 ->
		 '828613968b501dc00a97e08c73b118aa8876c26b8aac93df128502ab360f91bab50a51e088769a5c1eff4782ace147dce3642554199876374291f5d921629502').
		(128
		 ->
		 'b73d1929aa615934e61a871596b3f3b33359f42b8175602e89f7e06e5f658a243667807ed300314b95cacdd579f3e33abdfbe351909519a846d465c59582f321') }
		do: [ :each | self assert: (self sumOf: (ByteArray new: each key withAll: 97)) equals: each value ]
]

{ #category : 'tests' }
KafkaSha512Test >> testExamplesOfTheStandard [

	self
		assert: (self sumOf: 'abc' asByteArray)
		equals:
		'ddaf35a193617abacc417349ae20413112e6fa4e89a97ea20a9eeee64b55d39a2192992a274fc1a836ba3c23a3feebbd454d4423643ce80e2a9ac94fa54ca49f'.
	self
		assert: (self sumOf: #[  ])
		equals:
		'cf83e1357eefb8bdf1542850d66d8007d620e4050b5715dc83f4a921d36ce9ce47d0d13c5d85f2b0ff8318d2877eec2f63b931bd47417a81a538327af927da3e'
]
