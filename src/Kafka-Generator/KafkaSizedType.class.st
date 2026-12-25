"
I am a type whose values begin with their length: a string, bytes, or records. Records are bytes for me.

```
(KafkaFieldType named: 'string' in: nil) readExpressionNullable: true ""=> 'reader nullableString'""
```
"
Class {
	#name : 'KafkaSizedType',
	#superclass : 'KafkaFieldType',
	#instVars : [
		'name'
	],
	#category : 'Kafka-Generator-Descriptions',
	#package : 'Kafka-Generator',
	#tag : 'Descriptions'
}

{ #category : 'testing' }
KafkaSizedType class >> knows: aString [

	^ #( 'string' 'bytes' 'records' ) includes: aString
]

{ #category : 'accessing' }
KafkaSizedType >> defaultWithoutDescription [

	^ name = 'records' ifFalse: [ '' ]
]

{ #category : 'code' }
KafkaSizedType >> initialExpressionFor: aStringOrNil [

	aStringOrNil ifNil: [ ^ nil ].
	name = 'string' ifTrue: [ ^ aStringOrNil printString ].
	aStringOrNil ifNotEmpty: [ self error: 'Bytes with a default value are not expected' ].
	^ '#[  ]'
]

{ #category : 'accessing' }
KafkaSizedType >> name [

	^ name
]

{ #category : 'accessing' }
KafkaSizedType >> name: aString [

	name := aString
]

{ #category : 'code' }
KafkaSizedType >> readExpressionNullable: aBoolean [

	^ 'aReader ' , (self selectorNullable: aBoolean)
]

{ #category : 'code' }
KafkaSizedType >> selectorNullable: aBoolean [

	name = 'string' ifTrue: [
			^ aBoolean
				  ifTrue: [ 'nullableString' ]
				  ifFalse: [ 'string' ] ].
	^ aBoolean
		  ifTrue: [ 'nullableBytesValue' ]
		  ifFalse: [ 'bytesValue' ]
]

{ #category : 'code' }
KafkaSizedType >> writeExpressionFor: aName on: aWriterName nullable: aBoolean [

	^ '{1} {2}: {3}' format: {
			  aWriterName.
			  (self selectorNullable: aBoolean).
			  aName }
]
