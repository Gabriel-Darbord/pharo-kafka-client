"
I write the types of the Kafka protocol into bytes. I am the other side of KafkaReader.

```
KafkaWriter new int32: 42; string: 'hi'; contents ""=> #[0 0 0 42 0 2 104 105]""
```

A number that does not fit into its field signals KafkaUnwritableValue.

- bytes: longer than what is written, so that it does not grow for each value;
- size: how many bytes are written.
"
Class {
	#name : 'KafkaWriter',
	#superclass : 'Object',
	#instVars : [
		'bytes',
		'size',
		'flexible'
	],
	#category : 'Kafka-Protocol-Bytes',
	#package : 'Kafka-Protocol',
	#tag : 'Bytes'
}

{ #category : 'sizes' }
KafkaWriter class >> sizeOfVarint: anInteger [
	"How many bytes #varint: writes."

	| rest size |
	rest := anInteger < 0
		        ifTrue: [ -1 - (anInteger * 2) ]
		        ifFalse: [ anInteger * 2 ].
	size := 1.
	[ rest > 127 ] whileTrue: [
			rest := rest bitShift: -7.
			size := size + 1 ].
	^ size
]

{ #category : 'values' }
KafkaWriter >> array: aCollection do: aBlock [
	"The block writes one element."

	aCollection ifNil: [ self missing: 'array' ].
	self nullableArray: aCollection do: aBlock
]

{ #category : 'numbers' }
KafkaWriter >> boolean: aBoolean [

	self int8: (aBoolean
			 ifTrue: [ 1 ]
			 ifFalse: [ 0 ])
]

{ #category : 'accessing' }
KafkaWriter >> bytes [
	"What is written, and the free room after it."

	^ bytes
]

{ #category : 'values' }
KafkaWriter >> bytesValue: aByteArray [

	aByteArray ifNil: [ self missing: 'value of bytes' ].
	self nullableBytesValue: aByteArray
]

{ #category : 'accessing' }
KafkaWriter >> contents [

	^ bytes copyFrom: 1 to: size
]

{ #category : 'accessing' }
KafkaWriter >> flexible [

	^ flexible
]

{ #category : 'accessing' }
KafkaWriter >> flexible: aBoolean [
	"Whether lengths have a variable size."

	flexible := aBoolean
]

{ #category : 'numbers' }
KafkaWriter >> float64: aNumber [

	| start bits |
	bits := aNumber asFloat asIEEE64BitWord.
	start := self makeRoomFor: 8.
	self putLong: (bits bitShift: -32) at: start.
	self putLong: (bits bitAnd: 16rFFFFFFFF) at: start + 4
]

{ #category : 'initialization' }
KafkaWriter >> initialize [

	super initialize.
	bytes := ByteArray new: 128.
	size := 0.
	flexible := false
]

{ #category : 'numbers' }
KafkaWriter >> int16: anInteger [

	(anInteger between: -16r8000 and: 16r7FFF) ifFalse: [ self refuse: anInteger as: 'int16' ].
	self putShort: anInteger
]

{ #category : 'numbers' }
KafkaWriter >> int32: anInteger [

	(anInteger between: -16r80000000 and: 16r7FFFFFFF) ifFalse: [ self refuse: anInteger as: 'int32' ].
	self putLong: anInteger at: (self makeRoomFor: 4)
]

{ #category : 'numbers' }
KafkaWriter >> int32: anInteger at: start [
	"Writes over the four bytes there."

	self putLong: anInteger at: start
]

{ #category : 'numbers' }
KafkaWriter >> int64: anInteger [

	| start |
	(anInteger between: -16r8000000000000000 and: 16r7FFFFFFFFFFFFFFF) ifFalse: [ self refuse: anInteger as: 'int64' ].
	start := self makeRoomFor: 8.
	self putLong: (anInteger bitShift: -32) at: start.
	self putLong: (anInteger bitAnd: 16rFFFFFFFF) at: start + 4
]

{ #category : 'numbers' }
KafkaWriter >> int8: anInteger [

	(anInteger between: -128 and: 127) ifFalse: [ self refuse: anInteger as: 'int8' ].
	self putByte: (anInteger bitAnd: 255)
]

{ #category : 'private' }
KafkaWriter >> length: aCollection [
	"nil is -1."

	| length |
	length := aCollection ifNil: [ -1 ] ifNotNil: [ aCollection size ].
	flexible
		ifTrue: [ self unsignedVarint: length + 1 ]
		ifFalse: [ self int32: length ]
]

{ #category : 'private' }
KafkaWriter >> makeRoomFor: count [
	"Answers the index where the next bytes begin, and counts them as written."

	| start |
	start := size + 1.
	size := size + count.
	size > bytes size ifTrue: [ bytes := bytes grownBy: (bytes size max: size - bytes size) ].
	^ start
]

{ #category : 'errors' }
KafkaWriter >> missing: aString [

	KafkaUnwritableValue signal: ('A {1} is nil, and may not be in this version' format: { aString })
]

{ #category : 'values' }
KafkaWriter >> nullableArray: aCollection do: aBlock [

	self length: aCollection.
	aCollection ifNotNil: [ aCollection do: aBlock ]
]

{ #category : 'values' }
KafkaWriter >> nullableBytesValue: aByteArray [

	self length: aByteArray.
	aByteArray ifNotNil: [ self putBytes: aByteArray ]
]

{ #category : 'values' }
KafkaWriter >> nullableString: aString [

	| encoded |
	flexible ifFalse: [ ^ self shortNullableString: aString ].
	aString ifNil: [ ^ self unsignedVarint: 0 ].
	encoded := aString utf8Encoded.
	self unsignedVarint: encoded size + 1.
	self putBytes: encoded
]

{ #category : 'values' }
KafkaWriter >> nullableStruct: aStruct do: aBlock [
	"The block writes the structure when it is there."

	aStruct ifNil: [ ^ self int8: -1 ].
	self int8: 1.
	aBlock value: aStruct
]

{ #category : 'private' }
KafkaWriter >> putByte: anInteger [

	| start |
	start := self makeRoomFor: 1. "This can replace the bytes, so it comes first."
	bytes at: start put: anInteger
]

{ #category : 'values' }
KafkaWriter >> putBytes: aByteArray [
	"The bytes alone, without their length."

	self putBytes: aByteArray from: 1 to: aByteArray size
]

{ #category : 'values' }
KafkaWriter >> putBytes: aByteArray from: start to: stop [

	| index |
	index := self makeRoomFor: stop - start + 1.
	bytes
		replaceFrom: index
		to: size
		with: aByteArray
		startingAt: start
]

{ #category : 'private' }
KafkaWriter >> putLong: anInteger at: start [

	bytes at: start put: ((anInteger bitShift: -24) bitAnd: 255).
	bytes at: start + 1 put: ((anInteger bitShift: -16) bitAnd: 255).
	bytes at: start + 2 put: ((anInteger bitShift: -8) bitAnd: 255).
	bytes at: start + 3 put: (anInteger bitAnd: 255)
]

{ #category : 'private' }
KafkaWriter >> putShort: anInteger [

	| start |
	start := self makeRoomFor: 2.
	bytes at: start put: ((anInteger bitShift: -8) bitAnd: 255).
	bytes at: start + 1 put: (anInteger bitAnd: 255)
]

{ #category : 'errors' }
KafkaWriter >> refuse: aNumber as: aString [

	KafkaUnwritableValue signal: ('{1} does not fit into the type {2}' format: {
				 aNumber.
				 aString })
]

{ #category : 'initialization' }
KafkaWriter >> reset [
	"Begin again, with the same room."

	size := 0
]

{ #category : 'values' }
KafkaWriter >> shortNullableString: aString [
	"The old form, also in a flexible version. The header of a request needs it."

	| encoded |
	aString ifNil: [ ^ self int16: -1 ].
	encoded := aString utf8Encoded.
	self int16: encoded size.
	self putBytes: encoded
]

{ #category : 'accessing' }
KafkaWriter >> size [
	"How many bytes are written."

	^ size
]

{ #category : 'values' }
KafkaWriter >> string: aString [

	aString ifNil: [ self missing: 'string' ].
	self nullableString: aString
]

{ #category : 'values' }
KafkaWriter >> taggedFields: associations [
	"From the tag to the bytes, sorted by the tag."

	self unsignedVarint: associations size.
	associations do: [ :each |
			self unsignedVarint: each key.
			self unsignedVarint: each value size.
			self putBytes: each value ]
]

{ #category : 'numbers' }
KafkaWriter >> uint16: anInteger [

	(anInteger between: 0 and: 16rFFFF) ifFalse: [ self refuse: anInteger as: 'uint16' ].
	self putShort: anInteger
]

{ #category : 'numbers' }
KafkaWriter >> uint32: anInteger [

	(anInteger between: 0 and: 16rFFFFFFFF) ifFalse: [ self refuse: anInteger as: 'uint32' ].
	self putLong: anInteger at: (self makeRoomFor: 4)
]

{ #category : 'numbers' }
KafkaWriter >> uint8: anInteger [

	(anInteger between: 0 and: 255) ifFalse: [ self refuse: anInteger as: 'uint8' ].
	self putByte: anInteger
]

{ #category : 'numbers' }
KafkaWriter >> unsignedVarint: anInteger [
	"Seven bits in each byte, the low ones first. A byte above 127 says that another one follows. A number of 64 bits is written in the same way."

	| rest |
	anInteger < 0 ifTrue: [ self refuse: anInteger as: 'unsigned varint' ].
	rest := anInteger.
	[ rest > 127 ] whileTrue: [
			self putByte: (rest bitAnd: 127) + 128.
			rest := rest bitShift: -7 ].
	self putByte: rest
]

{ #category : 'values' }
KafkaWriter >> uuid: aUUID [

	self putBytes: aUUID uuidData
]

{ #category : 'numbers' }
KafkaWriter >> varint: anInteger [
	"Zigzag: 0, -1, 1, -2 and so on, so that numbers near zero are short. A number of 64 bits is written in the same way."

	self unsignedVarint: (anInteger < 0
			 ifTrue: [ -1 - (anInteger * 2) ]
			 ifFalse: [ anInteger * 2 ])
]
