"
I am an array, written '[]int32' for example.

```
(KafkaFieldType named: '[]int32' in: nil) elementType
```
"
Class {
	#name : 'KafkaArrayType',
	#superclass : 'KafkaFieldType',
	#instVars : [
		'elementType'
	],
	#category : 'Kafka-Generator-Descriptions',
	#package : 'Kafka-Generator',
	#tag : 'Descriptions'
}

{ #category : 'instance creation' }
KafkaArrayType class >> of: aType [

	^ self new elementType: aType
]

{ #category : 'code' }
KafkaArrayType >> defaultTestFor: aName default: aString nullable: aBoolean [

	^ (aBoolean
		   ifTrue: [ '({1} isNotNil and: [ {1} isEmpty ])' ]
		   ifFalse: [ '{1} isEmpty' ]) format: { aName }
]

{ #category : 'accessing' }
KafkaArrayType >> defaultWithoutDescription [

	^ ''
]

{ #category : 'accessing' }
KafkaArrayType >> elementType [

	^ elementType
]

{ #category : 'accessing' }
KafkaArrayType >> elementType: aType [

	elementType := aType
]

{ #category : 'code' }
KafkaArrayType >> initialExpressionFor: aStringOrNil [

	^ aStringOrNil ifNotNil: [ '#(  )' ]
]

{ #category : 'code' }
KafkaArrayType >> readExpressionNullable: aBoolean [

	^ 'aReader {1}: [ {2} ]' format: {
			  (aBoolean
				   ifTrue: [ 'nullableArrayOf' ]
				   ifFalse: [ 'arrayOf' ]).
			  (elementType readExpressionNullable: false) }
]

{ #category : 'accessing' }
KafkaArrayType >> struct [

	^ elementType struct
]

{ #category : 'code' }
KafkaArrayType >> writeExpressionFor: aName on: aWriterName nullable: aBoolean [

	^ '{1} {2}: {3} do: [ :each | {4} ]' format: {
			  aWriterName.
			  (aBoolean
				   ifTrue: [ 'nullableArray' ]
				   ifFalse: [ 'array' ]).
			  aName.
			  (elementType writeExpressionFor: 'each' on: aWriterName nullable: false) }
]
