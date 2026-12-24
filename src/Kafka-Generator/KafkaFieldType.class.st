"
I am the type of a field in a description of Apache Kafka. I say which expressions read and write a value of mine.

```
type := KafkaFieldType named: '[]int32' in: nil.
type readExpressionNullable: false ""=> 'reader arrayOf: [ reader int32 ]'""
```

My subclasses are the numbers, the values with a length, the structures and the arrays.
"
Class {
	#name : 'KafkaFieldType',
	#superclass : 'Object',
	#category : 'Kafka-Generator-Descriptions',
	#package : 'Kafka-Generator',
	#tag : 'Descriptions'
}

{ #category : 'instance creation' }
KafkaFieldType class >> named: aString in: aMessageType [
	"The message is asked for the structures. It can be nil when the name is not one of a structure."

	(aString beginsWith: '[]') ifTrue: [ ^ KafkaArrayType of: (self named: (aString allButFirst: 2) in: aMessageType) ].
	^ (KafkaFixedType knows: aString)
		  ifTrue: [ KafkaFixedType new name: aString ]
		  ifFalse: [
				  (KafkaSizedType knows: aString)
					  ifTrue: [ KafkaSizedType new name: aString ]
					  ifFalse: [ aMessageType structNamed: aString ] ]
]

{ #category : 'code' }
KafkaFieldType >> defaultTestFor: aName default: aString nullable: aBoolean [
	"The expression that says whether the variable has its default value, which is not nil."

	^ '{1} = {2}' format: {
			  aName.
			  (self initialExpressionFor: aString) }
]

{ #category : 'accessing' }
KafkaFieldType >> defaultWithoutDescription [
	"What Apache Kafka takes when the description does not say it."

	^ self subclassResponsibility
]

{ #category : 'code' }
KafkaFieldType >> initialExpressionFor: aStringOrNil [
	"The expression for the value that a new structure has, nil when it is nil."

	^ self subclassResponsibility
]

{ #category : 'code' }
KafkaFieldType >> readExpressionNullable: aBoolean [
	"The expression that reads a value. 'nullable' says that nil may come."

	^ self subclassResponsibility
]

{ #category : 'code' }
KafkaFieldType >> statement: aStatement unlessDefault: aName default: aStringOrNil nullable: aBoolean [
	"The statement, done only when the variable does not have its default value."

	aStringOrNil ifNil: [
			^ '{1} ifNotNil: [ {2} ]' format: {
					  aName.
					  aStatement } ].
	^ '{1} ifFalse: [ {2} ]' format: {
			  (self defaultTestFor: aName default: aStringOrNil nullable: aBoolean).
			  aStatement }
]

{ #category : 'accessing' }
KafkaFieldType >> struct [
	"The structure in me, nil when I am made of simple values only."

	^ nil
]

{ #category : 'code' }
KafkaFieldType >> writeExpressionFor: aName on: aWriterName nullable: aBoolean [
	"The expression that writes the value of the variable."

	^ self subclassResponsibility
]
