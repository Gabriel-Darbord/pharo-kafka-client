"
I read the types of the Kafka protocol from bytes.

```
reader := KafkaReader on: #[ 0 0 0 42 0 2 104 105 ].
reader int32. ""=> 42""
reader string ""=> 'hi'""
```

A message has a compact form in its later versions, which Kafka calls flexible: lengths are written with a variable size. #flexible: chooses it, and then the same messages read it.

Every length is compared with the bytes that are left before anything of this size is made. So a damaged length cannot take the memory. Such data signals KafkaDamagedData.

- position: the index of the next byte;
- limit: the index of the last byte that I may read.
"
Class {
	#name : 'KafkaReader',
	#superclass : 'Object',
	#instVars : [
		'bytes',
		'position',
		'limit',
		'flexible'
	],
	#category : 'Kafka-Protocol-Bytes',
	#package : 'Kafka-Protocol',
	#tag : 'Bytes'
}

{ #category : 'instance creation' }
KafkaReader class >> on: aByteArray [

	^ self on: aByteArray from: 1 to: aByteArray size
]

{ #category : 'instance creation' }
KafkaReader class >> on: aByteArray from: start to: stop [
	"Reads this part only. The bytes are not copied."

	^ self new setBytes: aByteArray from: start to: stop
]

{ #category : 'values' }
KafkaReader >> arrayOf: aBlock [
	"The block reads one element."

	^ (self nullableArrayOf: aBlock) ifNil: [ self missing: 'array' ]
]

{ #category : 'testing' }
KafkaReader >> atEnd [

	^ position > limit
]

{ #category : 'numbers' }
KafkaReader >> boolean [

	^ self uint8 ~= 0
]

{ #category : 'accessing' }
KafkaReader >> bytes [
	"All of the bytes, those outside of my part too."

	^ bytes
]

{ #category : 'values' }
KafkaReader >> bytesValue [

	^ self nullableBytesValue ifNil: [ self missing: 'value of bytes' ]
]

{ #category : 'errors' }
KafkaReader >> damaged: aString [

	^ KafkaDamagedData signal: aString
]

{ #category : 'accessing' }
KafkaReader >> flexible [

	^ flexible
]

{ #category : 'accessing' }
KafkaReader >> flexible: aBoolean [
	"Whether lengths have a variable size."

	flexible := aBoolean
]

{ #category : 'numbers' }
KafkaReader >> float64 [

	| high |
	self need: 8.
	high := self uint32.
	^ Float fromIEEE64Bit: (high bitShift: 32) + self uint32
]

{ #category : 'initialization' }
KafkaReader >> initialize [

	super initialize.
	flexible := false
]

{ #category : 'numbers' }
KafkaReader >> int16 [

	| number |
	number := self uint16.
	^ number > 16r7FFF
		  ifTrue: [ number - 16r10000 ]
		  ifFalse: [ number ]
]

{ #category : 'numbers' }
KafkaReader >> int32 [

	| number |
	number := self uint32.
	^ number > 16r7FFFFFFF
		  ifTrue: [ number - 16r100000000 ]
		  ifFalse: [ number ]
]

{ #category : 'numbers' }
KafkaReader >> int64 [

	| high |
	self need: 8.
	high := self int32.
	^ high * 16r100000000 + self uint32
]

{ #category : 'numbers' }
KafkaReader >> int8 [

	| byte |
	byte := self uint8.
	^ byte > 127
		  ifTrue: [ byte - 256 ]
		  ifFalse: [ byte ]
]

{ #category : 'private' }
KafkaReader >> length [
	"-1 stands for nil."

	^ flexible
		  ifTrue: [ self unsignedVarint - 1 ]
		  ifFalse: [ self int32 ]
]

{ #category : 'errors' }
KafkaReader >> missing: aString [

	^ self damaged: ('A {1} is nil, and may not be' format: { aString })
]

{ #category : 'errors' }
KafkaReader >> need: count [
	"Signals an error when there are not so many bytes left. Nothing is made before."

	position + count - 1 > limit ifTrue: [
			self damaged: ('The data ends too early: {1} bytes are needed, and only {2} are left' format: {
						 count.
						 self remaining }) ]
]

{ #category : 'reading' }
KafkaReader >> next: count [

	| start |
	start := self skip: count.
	^ bytes copyFrom: start to: start + count - 1
]

{ #category : 'values' }
KafkaReader >> nullableArrayOf: aBlock [
	"Each element has at least one byte, so an impossible size is seen at once."

	| size |
	size := self length.
	size = -1 ifTrue: [ ^ nil ].
	size < 0 ifTrue: [ self damaged: 'An array has a negative size: ' , size printString ].
	self need: size.
	^ (1 to: size) collect: [ :index | aBlock value ]
]

{ #category : 'values' }
KafkaReader >> nullableBytesValue [

	| size |
	size := self length.
	^ size = -1 ifFalse: [ self next: size ]
]

{ #category : 'values' }
KafkaReader >> nullableString [

	^ flexible
		  ifTrue: [ self stringOfSize: self unsignedVarint - 1 ]
		  ifFalse: [ self shortNullableString ]
]

{ #category : 'values' }
KafkaReader >> nullableStruct: aBlock [
	"The block reads the structure when it is there."

	^ self int8 < 0 ifFalse: [ aBlock value ]
]

{ #category : 'reading' }
KafkaReader >> part: count [
	"A reader for the next bytes, which I skip. Nothing is copied."

	| start |
	start := self skip: count.
	^ (self class on: bytes from: start to: start + count - 1)
		  flexible: flexible;
		  yourself
]

{ #category : 'accessing' }
KafkaReader >> position [
	"The index of the next byte."

	^ position
]

{ #category : 'accessing' }
KafkaReader >> remaining [
	"How many bytes are left."

	^ limit - position + 1
]

{ #category : 'initialization' }
KafkaReader >> setBytes: aByteArray from: start to: stop [

	bytes := aByteArray.
	position := start.
	limit := stop
]

{ #category : 'values' }
KafkaReader >> shortNullableString [
	"The old form, also in a flexible version. The header of a request needs it."

	^ self stringOfSize: self int16
]

{ #category : 'reading' }
KafkaReader >> skip: count [
	"Answers the index of the first byte that was skipped."

	| start |
	count < 0 ifTrue: [ self damaged: 'A length is negative: ' , count printString ].
	self need: count.
	start := position.
	position := position + count.
	^ start
]

{ #category : 'values' }
KafkaReader >> string [

	^ self nullableString ifNil: [ self missing: 'string' ]
]

{ #category : 'private' }
KafkaReader >> stringOfSize: size [

	size = -1 ifTrue: [ ^ nil ].
	^ [ (self next: size) utf8Decoded ]
		  on: ZnCharacterEncodingError
		  do: [ :error | self damaged: 'A string is not in UTF-8: ' , error messageText ]
]

{ #category : 'values' }
KafkaReader >> taggedFieldsDo: aBlock [
	"The block has the tag and a reader for the value."

	| count |
	count := self unsignedVarint.
	self need: count.
	count timesRepeat: [
			| tag |
			tag := self unsignedVarint.
			aBlock value: tag value: (self part: self unsignedVarint) ]
]

{ #category : 'numbers' }
KafkaReader >> uint16 [

	| start |
	start := self skip: 2.
	^ ((bytes at: start) bitShift: 8) + (bytes at: start + 1)
]

{ #category : 'numbers' }
KafkaReader >> uint32 [

	| start |
	start := self skip: 4.
	^ ((bytes at: start) bitShift: 24) + ((bytes at: start + 1) bitShift: 16) + ((bytes at: start + 2) bitShift: 8)
	  + (bytes at: start + 3)
]

{ #category : 'numbers' }
KafkaReader >> uint8 [

	^ bytes at: (self skip: 1)
]

{ #category : 'numbers' }
KafkaReader >> unsignedVarint [
	"Seven bits in each byte, the low ones first. A byte above 127 says that another one follows."

	| byte number shift |
	byte := self uint8.
	byte < 128 ifTrue: [ ^ byte ].
	number := byte - 128.
	shift := 7.
	[
		byte := self uint8.
		number := number + ((byte bitAnd: 127) bitShift: shift).
		shift := shift + 7.
		byte > 127 ] whileTrue: [ shift > 28 ifTrue: [ ^ self damaged: 'A number of variable size has more than 5 bytes' ] ].
	number > 16rFFFFFFFF ifTrue: [ ^ self damaged: 'A number of variable size has more than 32 bits' ].
	^ number
]

{ #category : 'numbers' }
KafkaReader >> unsignedVarlong [

	| byte number shift |
	number := shift := 0.
	[
		byte := self uint8.
		number := number + ((byte bitAnd: 127) bitShift: shift).
		shift := shift + 7.
		byte > 127 ] whileTrue: [ shift > 63 ifTrue: [ ^ self damaged: 'A number of variable size has more than 10 bytes' ] ].
	number > 16rFFFFFFFFFFFFFFFF ifTrue: [ ^ self damaged: 'A number of variable size has more than 64 bits' ].
	^ number
]

{ #category : 'values' }
KafkaReader >> uuid [

	^ UUID new
		  uuidData: (self next: 16);
		  yourself
]

{ #category : 'numbers' }
KafkaReader >> varint [
	"Zigzag: 0, -1, 1, -2 and so on, so that numbers near zero are short."

	^ self zigzag: self unsignedVarint
]

{ #category : 'numbers' }
KafkaReader >> varlong [

	^ self zigzag: self unsignedVarlong
]

{ #category : 'private' }
KafkaReader >> zigzag: anInteger [

	^ (anInteger bitAnd: 1) = 0
		  ifTrue: [ anInteger bitShift: -1 ]
		  ifFalse: [ -1 - (anInteger bitShift: -1) ]
]
