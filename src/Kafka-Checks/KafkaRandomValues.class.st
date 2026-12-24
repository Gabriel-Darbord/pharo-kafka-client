"
I make random values for the checks: numbers that are often at the end of their range, strings that are not only ASCII, bytes. The same seed gives the same values.

```
values := KafkaRandomValues seed: 1.
values numberOfBits: 32 signed: true.
values string
```
"
Class {
	#name : 'KafkaRandomValues',
	#superclass : 'Object',
	#instVars : [
		'random'
	],
	#category : 'Kafka-Checks-Messages',
	#package : 'Kafka-Checks',
	#tag : 'Messages'
}

{ #category : 'instance creation' }
KafkaRandomValues class >> seed: anInteger [

	^ self new seed: anInteger
]

{ #category : 'values' }
KafkaRandomValues >> bytes [

	^ self bytes: self size
]

{ #category : 'values' }
KafkaRandomValues >> bytes: size [

	^ (1 to: size) collect: [ :index | (random nextInteger: 256) - 1 ] as: ByteArray
]

{ #category : 'values' }
KafkaRandomValues >> character [

	| kind |
	kind := self upTo: 8.
	kind = 1 ifTrue: [ ^ Character codePoint: 16rA0 + (self upTo: 16r500) ].
	kind = 2 ifTrue: [ ^ Character codePoint: 16r4E00 + (self upTo: 16r1000) ].
	kind = 3 ifTrue: [ ^ Character codePoint: 16r1F300 + (self upTo: 16rFF) ].
	^ Character codePoint: 31 + (self upTo: 95)
]

{ #category : 'values' }
KafkaRandomValues >> numberOfBits: bits signed: aBoolean [

	| low kind |
	low := aBoolean
		       ifTrue: [ (1 bitShift: bits - 1) negated ]
		       ifFalse: [ 0 ].
	kind := self upTo: 8.
	kind = 1 ifTrue: [ ^ low ].
	kind = 2 ifTrue: [ ^ low + (1 bitShift: bits) - 1 ].
	kind = 3 ifTrue: [
			^ aBoolean
				  ifTrue: [ -1 ]
				  ifFalse: [ 1 ] ].
	kind = 4 ifTrue: [ ^ (self upTo: 100) - 1 ].
	^ low + (self bytes: bits // 8) asInteger
]

{ #category : 'values' }
KafkaRandomValues >> onceIn: anInteger [

	^ (random nextInteger: anInteger) = 1
]

{ #category : 'accessing' }
KafkaRandomValues >> seed: anInteger [

	random := Random seed: anInteger
]

{ #category : 'values' }
KafkaRandomValues >> size [
	"Mostly small, sometimes longer than what one byte can count."

	^ (self onceIn: 20)
		  ifTrue: [ 130 + (self upTo: 200) ]
		  ifFalse: [ (self upTo: 12) - 1 ]
]

{ #category : 'values' }
KafkaRandomValues >> string [

	^ (1 to: self size) collect: [ :index | self character ] as: String
]

{ #category : 'values' }
KafkaRandomValues >> upTo: anInteger [
	"From 1."

	^ random nextInteger: anInteger
]
