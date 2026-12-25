"
I am the superclass of the structures of the Kafka protocol: the messages, and the parts they are made of. My subclasses are generated from the descriptions of Apache Kafka, see KafkaCodeGenerator.

```
KafkaMetadataRequestTopic new name: 'greetings'
```

One class serves all the versions of a structure. A field that a version does not have is left out, or signals KafkaUnwritableValue when losing it would change the meaning.

A flexible version ends with tagged fields. Those that are not known here, from a newer broker, are kept in unknownTaggedFields, a sorted array of associations from the tag to the bytes, and written again.
"
Class {
	#name : 'KafkaStruct',
	#superclass : 'Object',
	#instVars : [
		'unknownTaggedFields'
	],
	#category : 'Kafka-Protocol-Bytes',
	#package : 'Kafka-Protocol',
	#tag : 'Bytes'
}

{ #category : 'instance creation' }
KafkaStruct class >> readFrom: aReader version: version [

	| new |
	new := self new.
	new readFrom: aReader version: version.
	^ new
]

{ #category : 'comparing' }
KafkaStruct >> = anObject [
	"Two structures with the same fields are equal."

	self == anObject ifTrue: [ ^ true ].
	self class = anObject class ifFalse: [ ^ false ].
	^ (1 to: self class instSize) allSatisfy: [ :index | (self instVarAt: index) = (anObject instVarAt: index) ]
]

{ #category : 'comparing' }
KafkaStruct >> hash [

	^ (1 to: self class instSize)
		  inject: self class hash
		  into: [ :hash :index | hash hashMultiply bitXor: (self instVarAt: index) hash ]
]

{ #category : 'initialization' }
KafkaStruct >> initialize [

	super initialize.
	unknownTaggedFields := #(  )
]

{ #category : 'printing' }
KafkaStruct >> printOn: aStream [

	aStream
		nextPutAll: self class name;
		nextPut: $(.
	self class instanceVariables
		do: [ :each |
				aStream
					nextPutAll: each name;
					nextPutAll: ': ';
					print: (each read: self) ]
		separatedBy: [ aStream space ].
	aStream nextPut: $)
]

{ #category : 'reading' }
KafkaStruct >> readFrom: aReader version: version [
	"Sets my fields, in the order of the description."

	self subclassResponsibility
]

{ #category : 'reading' }
KafkaStruct >> readTag: tag from: aReader version: version [
	"Answers whether the tag is known."

	^ false
]

{ #category : 'reading' }
KafkaStruct >> readTagsFrom: aReader version: version [

	aReader flexible ifFalse: [ ^ self ].
	aReader taggedFieldsDo: [ :tag :value |
			(self readTag: tag from: value version: version) ifFalse: [
				unknownTaggedFields := unknownTaggedFields copyWith: tag -> (value next: value remaining) ] ]
]

{ #category : 'private' }
KafkaStruct >> refuse: fieldName version: version [
	"The value would be lost, and the description says that it may not be."

	KafkaUnwritableValue signal: ('{1} in version {2} has no place for {3}' format: {
				 self class name.
				 version.
				 fieldName })
]

{ #category : 'writing' }
KafkaStruct >> tag: tag into: fields with: aBlock [
	"The block writes the value."

	| writer |
	writer := KafkaWriter new.
	writer flexible: true.
	aBlock value: writer.
	fields add: tag -> writer contents
]

{ #category : 'accessing' }
KafkaStruct >> unknownTaggedFields [

	^ unknownTaggedFields
]

{ #category : 'accessing' }
KafkaStruct >> unknownTaggedFields: associations [
	"From the tag to the bytes."

	unknownTaggedFields := associations
]

{ #category : 'writing' }
KafkaStruct >> writeOn: aWriter version: version [
	"Writes my fields, in the order of the description."

	self subclassResponsibility
]

{ #category : 'writing' }
KafkaStruct >> writeTagsInto: fields version: version [
	"Adds to the fields those of mine that have a tag, unless they have their default value. Most structures have none."

	
]

{ #category : 'writing' }
KafkaStruct >> writeTagsOn: aWriter version: version [

	| fields |
	fields := OrderedCollection new.
	self writeTagsInto: fields version: version.
	aWriter flexible ifFalse: [
			(fields isEmpty and: [ unknownTaggedFields isEmpty ]) ifFalse: [ self refuse: 'a tagged field' version: version ].
			^ self ].
	unknownTaggedFields ifNotEmpty: [ fields := fields , unknownTaggedFields sorted: [ :one :other | one key <= other key ] ].
	aWriter taggedFields: fields
]
