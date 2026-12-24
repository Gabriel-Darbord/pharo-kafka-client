"
I am a range of versions in a description of Apache Kafka, such as '3', '0-7', '9+' or 'none'.

```
range := KafkaVersionRange fromString: '9+'.
range includes: 12. ""=> true""
range conditionWithin: (KafkaVersionRange fromString: '0-13') ""=> 'version >= 9'""
```

- last: nil when the range has no end. An empty range has a last version below the first one.
"
Class {
	#name : 'KafkaVersionRange',
	#superclass : 'Object',
	#instVars : [
		'first',
		'last'
	],
	#category : 'Kafka-Generator-Descriptions',
	#package : 'Kafka-Generator',
	#tag : 'Descriptions'
}

{ #category : 'instance creation' }
KafkaVersionRange class >> fromString: aString [

	| parts |
	aString = 'none' ifTrue: [ ^ self none ].
	(aString endsWith: '+') ifTrue: [ ^ self new setFirst: aString allButLast asInteger last: nil ].
	parts := aString splitOn: $-.
	^ self new setFirst: parts first asInteger last: parts last asInteger
]

{ #category : 'instance creation' }
KafkaVersionRange class >> fromString: aStringOrNil ifNil: aRange [

	^ aStringOrNil ifNil: [ aRange ] ifNotNil: [ self fromString: aStringOrNil ]
]

{ #category : 'instance creation' }
KafkaVersionRange class >> none [

	^ self new setFirst: 0 last: -1
]

{ #category : 'operations' }
KafkaVersionRange >> & aRange [
	"The versions that both of us have."

	| start end |
	start := first max: aRange first.
	end := last ifNil: [ aRange last ] ifNotNil: [ aRange last ifNil: [ last ] ifNotNil: [ :other | last min: other ] ].
	^ self class new setFirst: start last: end
]

{ #category : 'code' }
KafkaVersionRange >> conditionWithin: aRange [
	"The expression that is true for my versions, when it is known that the version is in the range. nil when it is always true."

	| hasStart hasEnd |
	hasStart := first > aRange first.
	hasEnd := (self covers: (self class new setFirst: aRange last last: aRange last)) not.
	(hasStart and: [ hasEnd ]) ifTrue: [
			^ '(version between: {1} and: {2})' format: {
					  first.
					  last } ].
	hasStart ifTrue: [ ^ 'version >= ' , first printString ].
	hasEnd ifTrue: [ ^ 'version <= ' , last printString ].
	^ nil
]

{ #category : 'testing' }
KafkaVersionRange >> covers: aRange [
	"Whether I have all of its versions."

	aRange isEmpty ifTrue: [ ^ true ].
	^ first <= aRange first and: [ last isNil or: [ aRange last isNotNil and: [ aRange last <= last ] ] ]
]

{ #category : 'enumerating' }
KafkaVersionRange >> do: aBlock [

	first to: last do: aBlock
]

{ #category : 'accessing' }
KafkaVersionRange >> first [

	^ first
]

{ #category : 'testing' }
KafkaVersionRange >> includes: version [

	^ version >= first and: [ last isNil or: [ version <= last ] ]
]

{ #category : 'testing' }
KafkaVersionRange >> isEmpty [

	^ last isNotNil and: [ last < first ]
]

{ #category : 'testing' }
KafkaVersionRange >> isNotEmpty [

	^ self isEmpty not
]

{ #category : 'accessing' }
KafkaVersionRange >> last [

	^ last
]

{ #category : 'printing' }
KafkaVersionRange >> printOn: aStream [

	self isEmpty ifTrue: [ ^ aStream nextPutAll: 'none' ].
	aStream print: first.
	last ifNil: [ aStream nextPut: $+ ] ifNotNil: [
			last = first ifFalse: [
					aStream
						nextPut: $-;
						print: last ] ]
]

{ #category : 'initialization' }
KafkaVersionRange >> setFirst: aNumber last: aNumberOrNil [

	first := aNumber.
	last := aNumberOrNil
]
