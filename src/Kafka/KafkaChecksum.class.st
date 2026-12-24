"
I compute CRC-32C, the checksum of a batch of records.

```
KafkaChecksum of: '123456789' asByteArray ""=> 3808858755""
```

It is the CRC with the polynomial of Castagnoli, not the one of gzip. I take eight bytes at a time. My table has eight parts of 256 numbers: the part k tells what a byte becomes when k other bytes come after it.
"
Class {
	#name : 'KafkaChecksum',
	#superclass : 'Object',
	#classInstVars : [
		'table'
	],
	#category : 'Kafka-Records',
	#package : 'Kafka',
	#tag : 'Records'
}

{ #category : 'private' }
KafkaChecksum class >> newTable [

	| parts |
	parts := Array new: 8 * 256.
	0 to: 255 do: [ :byte |
			| number |
			number := byte.
			8 timesRepeat: [
					number := (number bitAnd: 1) = 1
						          ifTrue: [ (number bitShift: -1) bitXor: 16r82F63B78 ]
						          ifFalse: [ number bitShift: -1 ] ].
			parts at: byte + 1 put: number ].
	257 to: parts size do: [ :index |
			| previous |
			previous := parts at: index - 256.
			parts at: index put: ((previous bitShift: -8) bitXor: (parts at: (previous bitAnd: 255) + 1)) ].
	^ parts
]

{ #category : 'computing' }
KafkaChecksum class >> of: aByteArray [

	^ self of: aByteArray from: 1 to: aByteArray size
]

{ #category : 'computing' }
KafkaChecksum class >> of: aByteArray from: start to: stop [
	"Eight bytes at a time, then those that are left."

	| crc index parts low high |
	parts := self table.
	crc := 16rFFFFFFFF.
	index := start.
	[ index + 7 <= stop ] whileTrue: [
			low := crc bitXor: (aByteArray uint32AtOffset: index - 1).
			high := aByteArray uint32AtOffset: index + 3.
			crc := (((parts at: (low bitAnd: 255) + 1793) bitXor: (parts at: ((low bitShift: -8) bitAnd: 255) + 1537)) bitXor:
				        ((parts at: ((low bitShift: -16) bitAnd: 255) + 1281) bitXor: (parts at: (low bitShift: -24) + 1025))) bitXor:
				       (((parts at: (high bitAnd: 255) + 769) bitXor: (parts at: ((high bitShift: -8) bitAnd: 255) + 513)) bitXor:
					        ((parts at: ((high bitShift: -16) bitAnd: 255) + 257) bitXor: (parts at: (high bitShift: -24) + 1))).
			index := index + 8 ].
	index to: stop do: [ :each | crc := (crc bitShift: -8) bitXor: (parts at: ((crc bitXor: (aByteArray at: each)) bitAnd: 255) + 1) ].
	^ crc bitXor: 16rFFFFFFFF
]

{ #category : 'private' }
KafkaChecksum class >> table [

	^ table ifNil: [ table := self newTable ]
]
