"
I am a type whose values all have the same size: a number, a boolean or a UUID. None of them can be nil.

```
(KafkaFieldType named: 'int32' in: nil) readExpressionNullable: false ""=> 'reader int32'""
```
"
Class {
	#name : 'KafkaFixedType',
	#superclass : 'KafkaFieldType',
	#instVars : [
		'name'
	],
	#category : 'Kafka-Generator-Descriptions',
	#package : 'Kafka-Generator',
	#tag : 'Descriptions'
}

{ #category : 'testing' }
KafkaFixedType class >> knows: aString [

	^ #( 'bool' 'int8' 'int16' 'uint16' 'int32' 'uint32' 'int64' 'float64' 'uuid' ) includes: aString
]

{ #category : 'accessing' }
KafkaFixedType >> defaultWithoutDescription [

	name = 'bool' ifTrue: [ ^ 'false' ].
	^ name = 'uuid'
		  ifTrue: [ 'nilUUID' ]
		  ifFalse: [ '0' ]
]

{ #category : 'code' }
KafkaFixedType >> initialExpressionFor: aString [

	name = 'uuid' ifTrue: [ ^ 'UUID nilUUID' ].
	^ (aString beginsWith: '0x')
		  ifTrue: [ '16r' , (aString allButFirst: 2) asUppercase ]
		  ifFalse: [ aString ]
]

{ #category : 'accessing' }
KafkaFixedType >> name [

	^ name
]

{ #category : 'accessing' }
KafkaFixedType >> name: aString [

	name := aString
]

{ #category : 'code' }
KafkaFixedType >> readExpressionNullable: aBoolean [

	^ 'aReader ' , self selector
]

{ #category : 'code' }
KafkaFixedType >> selector [
	"What the reader and the writer call me."

	^ name = 'bool'
		  ifTrue: [ 'boolean' ]
		  ifFalse: [ name ]
]

{ #category : 'code' }
KafkaFixedType >> statement: aStatement unlessDefault: aName default: aString nullable: aBoolean [

	name = 'bool' ifFalse: [
			^ super
				  statement: aStatement
				  unlessDefault: aName
				  default: aString
				  nullable: aBoolean ].
	^ '{1} {2}: [ {3} ]' format: {
			  aName.
			  (aString = 'true'
				   ifTrue: [ 'ifFalse' ]
				   ifFalse: [ 'ifTrue' ]).
			  aStatement }
]

{ #category : 'code' }
KafkaFixedType >> writeExpressionFor: aName on: aWriterName nullable: aBoolean [

	^ '{1} {2}: {3}' format: {
			  aWriterName.
			  self selector.
			  aName }
]
