"
I am a structure: some fields in an order. A message has me as a part, or is one itself.

```
message := (KafkaDescriptions in: 'protocol' asFileReference) messageNamed: 'MetadataRequest'.
(message structNamed: 'MetadataRequestTopic') className ""=> 'KafkaMetadataRequestTopic'""
```

- message: the KafkaMessageType that I belong to;
- versions: those in which I can appear.
"
Class {
	#name : 'KafkaStructType',
	#superclass : 'KafkaFieldType',
	#instVars : [
		'name',
		'message',
		'fields',
		'versions'
	],
	#category : 'Kafka-Generator-Descriptions',
	#package : 'Kafka-Generator',
	#tag : 'Descriptions'
}

{ #category : 'accessing' }
KafkaStructType >> className [
	"The name of the message, then mine without what it repeats."

	| kind rest |
	kind := message kind capitalized.
	rest := self name: name without: message name.
	rest := self name: rest without: (message name withoutSuffix: kind).
	^ message className , (rest withoutSuffix: kind)
]

{ #category : 'accessing' }
KafkaStructType >> defaultWithoutDescription [

	^ ''
]

{ #category : 'accessing' }
KafkaStructType >> fields [

	^ fields
]

{ #category : 'code' }
KafkaStructType >> initialExpressionFor: aStringOrNil [

	^ aStringOrNil ifNotNil: [ self className , ' new' ]
]

{ #category : 'accessing' }
KafkaStructType >> message [

	^ message
]

{ #category : 'accessing' }
KafkaStructType >> name [

	^ name
]

{ #category : 'private' }
KafkaStructType >> name: aString without: aPrefix [
	"Only a whole word goes: 'FetchTopic' becomes 'Topic', and 'FetchableTopic' stays."

	| rest |
	rest := aString withoutPrefix: aPrefix.
	^ (rest isNotEmpty and: [ rest first isUppercase ])
		  ifTrue: [ rest ]
		  ifFalse: [ aString ]
]

{ #category : 'code' }
KafkaStructType >> readExpressionNullable: aBoolean [

	| expression |
	expression := self className , ' readFrom: aReader version: version'.
	^ aBoolean
		  ifTrue: [ 'aReader nullableStruct: [ {1} ]' format: { expression } ]
		  ifFalse: [ expression ]
]

{ #category : 'initialization' }
KafkaStructType >> readFields: descriptions [
	"The dictionaries of the fields. A field can describe a structure on its way."

	fields := descriptions collect: [ :each | KafkaField fromDescription: each in: self ]
]

{ #category : 'initialization' }
KafkaStructType >> setName: aString message: aMessageType versions: aRange [

	name := aString.
	message := aMessageType.
	versions := aRange
]

{ #category : 'accessing' }
KafkaStructType >> struct [

	^ self
]

{ #category : 'accessing' }
KafkaStructType >> taggedFields [
	"In the order in which they are written."

	^ (fields select: [ :each | each isTagged ]) sorted: [ :one :other | one tag <= other tag ]
]

{ #category : 'accessing' }
KafkaStructType >> untaggedFields [

	^ fields reject: [ :each | each isTagged ]
]

{ #category : 'accessing' }
KafkaStructType >> versions [

	^ versions
]

{ #category : 'code' }
KafkaStructType >> writeExpressionFor: aName on: aWriterName nullable: aBoolean [

	^ aBoolean
		  ifTrue: [
				  '{1} nullableStruct: {2} do: [ :each | each writeOn: {1} version: version ]' format: {
						  aWriterName.
						  aName } ]
		  ifFalse: [
				  '{1} writeOn: {2} version: version' format: {
						  aName.
						  aWriterName } ]
]
