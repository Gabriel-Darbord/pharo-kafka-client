"
I am one field of a structure in a description of Apache Kafka.

```
message := (KafkaDescriptions in: 'protocol' asFileReference) messageNamed: 'MetadataRequest'.
(message fields first: 1) first variableName ""=> 'topics'""
```

- versions: those that have me;
- nullableVersions: those in which I can be nil;
- taggedVersions, tag: when I am among the tagged fields at the end, and my number there;
- default: my value when a message does not have me, a string, or nil when the description says 'null';
- isIgnorable: whether my value may be lost in a version that does not have me;
- isAlwaysShort: whether my length has its old form in flexible versions too.
"
Class {
	#name : 'KafkaField',
	#superclass : 'Object',
	#instVars : [
		'name',
		'type',
		'versions',
		'nullableVersions',
		'taggedVersions',
		'tag',
		'default',
		'isIgnorable',
		'isAlwaysShort',
		'about'
	],
	#category : 'Kafka-Generator-Descriptions',
	#package : 'Kafka-Generator',
	#tag : 'Descriptions'
}

{ #category : 'instance creation' }
KafkaField class >> fromDescription: aDictionary in: aStructType [

	^ self new readDescription: aDictionary in: aStructType
]

{ #category : 'accessing' }
KafkaField >> about [

	^ about
]

{ #category : 'code' }
KafkaField >> initialExpression [

	^ type initialExpressionFor: default
]

{ #category : 'testing' }
KafkaField >> isIgnorable [

	^ isIgnorable
]

{ #category : 'testing' }
KafkaField >> isNullable [
	"Whether I can be nil in one version at least."

	^ nullableVersions isNotEmpty
]

{ #category : 'testing' }
KafkaField >> isTagged [

	^ taggedVersions isNotEmpty
]

{ #category : 'accessing' }
KafkaField >> name [

	^ name
]

{ #category : 'code' }
KafkaField >> nilConditionWithin: aRange [
	"The expression that is true for the versions in which I can be nil. nil when it needs no test."

	| mine |
	self isNullable ifFalse: [ ^ nil ].
	mine := aRange & versions.
	^ nullableVersions & mine conditionWithin: mine
]

{ #category : 'accessing' }
KafkaField >> nullableVersions [

	^ nullableVersions
]

{ #category : 'initialization' }
KafkaField >> readDescription: aDictionary in: aStructType [

	name := aDictionary at: 'name'.
	about := aDictionary at: 'about' ifAbsent: [ '' ].
	tag := aDictionary at: 'tag' ifAbsent: [ nil ].
	isIgnorable := aDictionary at: 'ignorable' ifAbsent: [ false ].
	isAlwaysShort := (aDictionary at: 'flexibleVersions' ifAbsent: [ '' ]) = 'none'.
	self readVersions: aDictionary.
	self readType: aDictionary in: aStructType
]

{ #category : 'code' }
KafkaField >> readExpression [

	isAlwaysShort ifTrue: [ ^ 'aReader shortNullableString' ].
	^ type readExpressionNullable: self isNullable
]

{ #category : 'initialization' }
KafkaField >> readType: aDictionary in: aStructType [
	"The fields in me describe a structure, which the message must know before my type is looked for."

	| typeName |
	typeName := aDictionary at: 'type'.
	aDictionary at: 'fields' ifPresent: [ :fields |
		(aStructType message addStructNamed: (typeName withoutPrefix: '[]') versions: aStructType versions & versions) readFields:
			fields ].
	type := KafkaFieldType named: typeName in: aStructType message.
	default := aDictionary at: 'default' ifPresent: [ :value | value asString ] ifAbsent: [ type defaultWithoutDescription ].
	default = 'null' ifTrue: [ default := nil ]
]

{ #category : 'initialization' }
KafkaField >> readVersions: aDictionary [

	versions := KafkaVersionRange fromString: (aDictionary at: 'versions').
	nullableVersions := KafkaVersionRange fromString: (aDictionary at: 'nullableVersions' ifAbsent: [ 'none' ]).
	taggedVersions := KafkaVersionRange fromString: (aDictionary at: 'taggedVersions' ifAbsent: [ 'none' ]).
	(taggedVersions isEmpty or: [ taggedVersions covers: versions ]) ifFalse: [
		self error: name , ' has a tag in a part of its versions only, which is not expected' ]
]

{ #category : 'accessing' }
KafkaField >> tag [

	^ tag
]

{ #category : 'accessing' }
KafkaField >> type [

	^ type
]

{ #category : 'code' }
KafkaField >> unlessDefault: aStatement [

	^ type
		  statement: aStatement
		  unlessDefault: self variableName
		  default: default
		  nullable: self isNullable
]

{ #category : 'accessing' }
KafkaField >> variableName [

	^ name uncapitalized
]

{ #category : 'accessing' }
KafkaField >> versions [

	^ versions
]

{ #category : 'code' }
KafkaField >> writeExpressionOn: aWriterName [

	isAlwaysShort ifTrue: [
			^ '{1} shortNullableString: {2}' format: {
					  aWriterName.
					  self variableName } ].
	^ type writeExpressionFor: self variableName on: aWriterName nullable: self isNullable
]
