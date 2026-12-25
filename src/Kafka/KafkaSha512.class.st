"
I am the hash SHA-512 of FIPS PUB 180-4, which Pharo does not have. The authentication SCRAM-SHA-512 needs me.

```
(KafkaSha512 hashMessage: 'abc' utf8Encoded) hex
```

SHA-512 counts with words of 64 bits. In Pharo these would be large integers, which are slow. So I keep each word as two halves of 32 bits, the high one first.

- totals: the eight words of the state;
- words: the eighty words that a block of 128 bytes is expanded to.
"
Class {
	#name : 'KafkaSha512',
	#superclass : 'HashFunction',
	#instVars : [
		'totals',
		'words'
	],
	#classInstVars : [
		'roundConstants',
		'startValues'
	],
	#category : 'Kafka-Security',
	#package : 'Kafka',
	#tag : 'Security'
}

{ #category : 'accessing' }
KafkaSha512 class >> blockSize [

	^ 128
]

{ #category : 'private' }
KafkaSha512 class >> halvesOf: integers [
	"The low 64 bits of each, as two halves."

	^ integers
		  flatCollect: [ :each |
				  {
					  ((each bitShift: -32) bitAnd: 16rFFFFFFFF).
					  (each bitAnd: 16rFFFFFFFF) } ]
		  as: Array
]

{ #category : 'accessing' }
KafkaSha512 class >> hashSize [

	^ 64
]

{ #category : 'accessing' }
KafkaSha512 class >> roundConstants [
	"The first 64 bits of the fractions of the cube roots of the first 80 primes."

	^ roundConstants ifNil: [
		  roundConstants := self halvesOf: ((Integer primesUpTo: 410) collect: [ :each | (each bitShift: 192) nthRootTruncated: 3 ]) ]
]

{ #category : 'accessing' }
KafkaSha512 class >> startValues [
	"The first 64 bits of the fractions of the square roots of the first 8 primes."

	^ startValues ifNil: [
		  startValues := self halvesOf: ((Integer primesUpTo: 20) collect: [ :each | (each bitShift: 128) nthRootTruncated: 2 ]) ]
]

{ #category : 'private' }
KafkaSha512 >> add: halves [

	1 to: 15 by: 2 do: [ :i |
			| low |
			low := (totals at: i + 1) + (halves at: i + 1).
			totals at: i put: ((totals at: i) + (halves at: i) + (low bitShift: -32) bitAnd: 16rFFFFFFFF).
			totals at: i + 1 put: (low bitAnd: 16rFFFFFFFF) ]
]

{ #category : 'private' }
KafkaSha512 >> expand: aByteArray from: start [
	"Rotations by more than 32 bits exchange the halves. A shift to the left comes after a mask when its result would not be a small integer any more."

	| reader |
	reader := KafkaReader on: aByteArray from: start to: start + 127.
	1 to: 32 do: [ :each | words at: each put: reader uint32 ].
	33 to: 159 by: 2 do: [ :i |
			| high low s0High s0Low s1High s1Low |
			high := words at: i - 30.
			low := words at: i - 29.
			s0High := (((high bitShift: -1) bitXor: ((low bitAnd: 1) bitShift: 31)) bitXor:
				           ((high bitShift: -8) bitXor: (low bitShift: 24))) bitXor: (high bitShift: -7).
			s0Low := (((low bitShift: -1) bitXor: ((high bitAnd: 1) bitShift: 31)) bitXor: ((low bitShift: -8) bitXor: (high bitShift: 24)))
				         bitXor: ((low bitShift: -7) bitXor: (high bitShift: 25)).
			high := words at: i - 4.
			low := words at: i - 3.
			s1High := (((high bitShift: -19) bitXor: (low bitShift: 13)) bitXor: ((low bitShift: -29) bitXor: (high bitShift: 3))) bitXor:
				          (high bitShift: -6).
			s1Low := (((low bitShift: -19) bitXor: (high bitShift: 13)) bitXor: ((high bitShift: -29) bitXor: (low bitShift: 3))) bitXor:
				         ((low bitShift: -6) bitXor: (high bitShift: 26)).
			low := (s0Low bitAnd: 16rFFFFFFFF) + (s1Low bitAnd: 16rFFFFFFFF) + (words at: i - 31) + (words at: i - 13).
			high := (s0High bitAnd: 16rFFFFFFFF) + (s1High bitAnd: 16rFFFFFFFF) + (words at: i - 32) + (words at: i - 14)
			        + (low bitShift: -32).
			words at: i put: (high bitAnd: 16rFFFFFFFF).
			words at: i + 1 put: (low bitAnd: 16rFFFFFFFF) ]
]

{ #category : 'accessing' }
KafkaSha512 >> hashStream: aPositionableStream [
	"Of all that is left in the stream."

	| bytes |
	bytes := self padded: aPositionableStream upToEnd.
	totals := self class startValues copy.
	words := Array new: 160.
	1 to: bytes size by: 128 do: [ :start |
			self expand: bytes from: start.
			self mix ].
	^ self totalBytes
]

{ #category : 'private' }
KafkaSha512 >> mix [
	"The 80 rounds. The names are those of the standard, each with a high half and a low one."

	| constants aH aL bH bL cH cL dH dL eH eL fH fL gH gL hH hL |
	constants := self class roundConstants.
	aH := totals first.
	aL := totals at: 2.
	bH := totals at: 3.
	bL := totals at: 4.
	cH := totals at: 5.
	cL := totals at: 6.
	dH := totals at: 7.
	dL := totals at: 8.
	eH := totals at: 9.
	eL := totals at: 10.
	fH := totals at: 11.
	fL := totals at: 12.
	gH := totals at: 13.
	gL := totals at: 14.
	hH := totals at: 15.
	hL := totals at: 16.
	1 to: 159 by: 2 do: [ :i |
			| sumH sumL t1H t1L t2H t2L |
			sumH := (((eH bitShift: -14) bitXor: (eL bitShift: 18)) bitXor: ((eH bitShift: -18) bitXor: (eL bitShift: 14))) bitXor:
				        ((eL bitShift: -9) bitXor: (eH bitShift: 23)).
			sumL := (((eL bitShift: -14) bitXor: (eH bitShift: 18)) bitXor: ((eL bitShift: -18) bitXor: (eH bitShift: 14))) bitXor:
				        ((eH bitShift: -9) bitXor: (eL bitShift: 23)).
			t1L := hL + (sumL bitAnd: 16rFFFFFFFF) + (gL bitXor: (eL bitAnd: (fL bitXor: gL))) + (constants at: i + 1) + (words at: i + 1).
			t1H := hH + (sumH bitAnd: 16rFFFFFFFF) + (gH bitXor: (eH bitAnd: (fH bitXor: gH))) + (constants at: i) + (words at: i)
			       + (t1L bitShift: -32).
			t1L := t1L bitAnd: 16rFFFFFFFF.
			sumH := (((aH bitShift: -28) bitXor: (aL bitShift: 4)) bitXor: ((aL bitShift: -2) bitXor: ((aH bitAnd: 3) bitShift: 30)))
				        bitXor: ((aL bitShift: -7) bitXor: (aH bitShift: 25)).
			sumL := (((aL bitShift: -28) bitXor: (aH bitShift: 4)) bitXor: ((aH bitShift: -2) bitXor: ((aL bitAnd: 3) bitShift: 30)))
				        bitXor: ((aH bitShift: -7) bitXor: (aL bitShift: 25)).
			t2L := (sumL bitAnd: 16rFFFFFFFF) + ((aL bitAnd: bL) bitOr: (cL bitAnd: (aL bitOr: bL))).
			t2H := (sumH bitAnd: 16rFFFFFFFF) + ((aH bitAnd: bH) bitOr: (cH bitAnd: (aH bitOr: bH))).
			hH := gH.
			hL := gL.
			gH := fH.
			gL := fL.
			fH := eH.
			fL := eL.
			eL := dL + t1L.
			eH := dH + t1H + (eL bitShift: -32) bitAnd: 16rFFFFFFFF.
			eL := eL bitAnd: 16rFFFFFFFF.
			dH := cH.
			dL := cL.
			cH := bH.
			cL := bL.
			bH := aH.
			bL := aL.
			aL := t1L + t2L.
			aH := t1H + t2H + (aL bitShift: -32) bitAnd: 16rFFFFFFFF.
			aL := aL bitAnd: 16rFFFFFFFF ].
	self add: {
			aH.
			aL.
			bH.
			bL.
			cH.
			cL.
			dH.
			dL.
			eH.
			eL.
			fH.
			fL.
			gH.
			gL.
			hH.
			hL }
]

{ #category : 'private' }
KafkaSha512 >> padded: aByteArray [
	"A bit 1, zeros, and the count of the bits, up to a multiple of 128 bytes. The count has 16 bytes, and the last 8 are enough here."

	| size padded |
	size := aByteArray size.
	padded := ByteArray new: (size + 17 roundUpTo: 128).
	padded
		replaceFrom: 1
		to: size
		with: aByteArray
		startingAt: 1;
		at: size + 1 put: 128;
		replaceFrom: padded size - 7
		to: padded size
		with: (size * 8 asByteArrayOfSize: 8)
		startingAt: 1.
	^ padded
]

{ #category : 'private' }
KafkaSha512 >> totalBytes [

	| writer |
	writer := KafkaWriter new.
	totals do: [ :each | writer uint32: each ].
	^ writer contents
]
