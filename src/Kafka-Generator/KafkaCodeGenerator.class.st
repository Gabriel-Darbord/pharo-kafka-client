"
I write the classes of the package Kafka-Messages from the descriptions of Apache Kafka, which are in the directory protocol of this repository.

```
generator := KafkaCodeGenerator in: 'protocol' asFileReference.
generator install. ""makes the classes, and removes those that are no longer described""
generator differences ""=> an empty array""
```

The same descriptions always give the same source, character by character. A test compares it with what is loaded, so nobody can change the generated classes by hand without being told.
"
Class {
	#name : 'KafkaCodeGenerator',
	#superclass : 'Object',
	#instVars : [
		'descriptions'
	],
	#category : 'Kafka-Generator-Code',
	#package : 'Kafka-Generator',
	#tag : 'Code'
}

{ #category : 'instance creation' }
KafkaCodeGenerator class >> in: aFileReference [
	"The directory with the descriptions."

	^ self new descriptions: (KafkaDescriptions in: aFileReference)
]

{ #category : 'instance creation' }
KafkaCodeGenerator class >> ofRepository [

	^ self new descriptions: KafkaDescriptions ofRepository
]

{ #category : 'methods' }
KafkaCodeGenerator >> addAccessorsFor: aField to: aGeneratedClass [

	| name |
	name := aField variableName.
	aGeneratedClass
		addMethod: name in: 'accessing' source: (String streamContents: [ :stream |
						 stream
							 nextPutAll: name;
							 cr;
							 tab;
							 nextPut: $";
							 nextPutAll: ((aField about trimBoth substrings joinUsing: ' ') copyReplaceAll: '"' with: '""');
							 nextPut: $";
							 cr;
							 cr;
							 tab;
							 nextPutAll: '^ ';
							 nextPutAll: name ]);
		addMethod: name , ':' in: 'accessing' source: (self method: name , ': anObject' lines: { (name , ' := anObject') })
]

{ #category : 'methods' }
KafkaCodeGenerator >> addFieldsOf: aStructType to: aGeneratedClass [

	aStructType fields do: [ :each | self addAccessorsFor: each to: aGeneratedClass ].
	self addInitializationOf: aStructType to: aGeneratedClass.
	self addReadingOf: aStructType to: aGeneratedClass.
	self addWritingOf: aStructType to: aGeneratedClass.
	aStructType taggedFields ifNotEmpty: [ :tagged |
			self addTagReading: tagged of: aStructType to: aGeneratedClass.
			self addTagWriting: tagged of: aStructType to: aGeneratedClass ]
]

{ #category : 'methods' }
KafkaCodeGenerator >> addInitializationOf: aStructType to: aGeneratedClass [

	| lines |
	lines := OrderedCollection with: 'super initialize'.
	aStructType fields do: [ :each |
			each initialExpression ifNotNil: [ :expression |
					lines add: ('{1} := {2}' format: {
								 each variableName.
								 expression }) ] ].
	lines size = 1 ifTrue: [ ^ self ].
	aGeneratedClass addMethod: #initialize in: 'initialization' source: (self method: 'initialize' lines: lines)
]

{ #category : 'statements' }
KafkaCodeGenerator >> addNilTestOf: aField in: aRange else: aString to: lines [
	"Only when the field can be nil in some of its versions and not in all."

	(aField nilConditionWithin: aRange) ifNotNil: [ :condition |
			lines add: ('({1} or: [ {2} isNotNil ]) ifFalse: [ {3} ]' format: {
						 condition.
						 aField variableName.
						 (aString format: { aField variableName }) }) ]
]

{ #category : 'methods' }
KafkaCodeGenerator >> addReadingOf: aStructType to: aGeneratedClass [

	| lines |
	lines := OrderedCollection new.
	aStructType untaggedFields do: [ :each | self addReadingOfField: each in: aStructType versions to: lines ].
	lines add: 'self readTagsFrom: aReader version: version'.
	aGeneratedClass
		addMethod: #readFrom:version:
		in: 'reading'
		source: (self method: 'readFrom: aReader version: version' lines: lines)
]

{ #category : 'statements' }
KafkaCodeGenerator >> addReadingOfField: aField in: aRange to: lines [

	| statement condition |
	statement := self readingOf: aField.
	condition := aField versions conditionWithin: aRange.
	lines add: (condition ifNil: [ statement ] ifNotNil: [
				 '{1} ifTrue: [ {2} ]' format: {
						 condition.
						 statement } ]).
	self
		addNilTestOf: aField
		in: aRange
		else: 'aReader missing: ''{1}'''
		to: lines
]

{ #category : 'methods' }
KafkaCodeGenerator >> addRequest: aMessageType to: aGeneratedClass [

	aGeneratedClass
		addClassMethod: #apiKey in: 'accessing' source: (self answer: aMessageType apiKey for: 'apiKey');
		addClassMethod: #responseClass
		in: 'accessing'
		source: (self method: 'responseClass' lines: { ('^ ' , aMessageType responseClassName) })
]

{ #category : 'methods' }
KafkaCodeGenerator >> addTagReading: fields of: aStructType to: aGeneratedClass [

	| lines |
	lines := fields collect: [ :each | self tagReadingOf: each in: aStructType versions ] as: OrderedCollection.
	lines add: '^ false'.
	aGeneratedClass
		addMethod: #readTag:from:version:
		in: 'reading'
		source: (self method: 'readTag: tag from: aReader version: version' lines: lines)
]

{ #category : 'methods' }
KafkaCodeGenerator >> addTagWriting: fields of: aStructType to: aGeneratedClass [

	| lines |
	lines := OrderedCollection new.
	fields do: [ :each |
			self
				addWriting: (each unlessDefault: ('self tag: {1} into: fields with: [ :writer | {2} ]' format: {
								  each tag.
								  (each writeExpressionOn: 'writer') }))
				of: each
				in: aStructType versions
				to: lines ].
	aGeneratedClass
		addMethod: #writeTagsInto:version:
		in: 'writing'
		source: (self method: 'writeTagsInto: fields version: version' lines: lines)
]

{ #category : 'methods' }
KafkaCodeGenerator >> addVersionsOf: aMessageType to: aGeneratedClass [

	| flexible |
	flexible := aMessageType flexibleVersions & aMessageType versions.
	aGeneratedClass
		addClassMethod: #oldestVersion in: 'versions' source: (self answer: aMessageType versions first for: 'oldestVersion');
		addClassMethod: #newestVersion in: 'versions' source: (self answer: aMessageType versions last for: 'newestVersion');
		addClassMethod: #oldestFlexibleVersion
		in: 'versions'
		source: (self answer: (flexible isEmpty ifFalse: [ flexible first ]) for: 'oldestFlexibleVersion')
]

{ #category : 'statements' }
KafkaCodeGenerator >> addWriting: aStatement of: aField in: aRange to: lines [
	"A value that has no place in the version may be lost only when the description says so."

	| condition refusal |
	condition := aField versions conditionWithin: aRange.
	condition ifNil: [ ^ lines add: aStatement ].
	aField isIgnorable ifTrue: [
			^ lines add: ('{1} ifTrue: [ {2} ]' format: {
						   condition.
						   aStatement }) ].
	refusal := aField unlessDefault: ('self refuse: ''{1}'' version: version' format: { aField variableName }).
	lines add: (String streamContents: [ :stream |
				 stream
					 nextPutAll: condition;
					 cr;
					 tab: 2;
					 nextPutAll: ('ifTrue: [ {1} ]' format: { aStatement });
					 cr;
					 tab: 2;
					 nextPutAll: ('ifFalse: [ {1} ]' format: { refusal }) ])
]

{ #category : 'methods' }
KafkaCodeGenerator >> addWritingOf: aStructType to: aGeneratedClass [

	| lines |
	lines := OrderedCollection new.
	aStructType untaggedFields do: [ :each |
			self
				addNilTestOf: each
				in: aStructType versions
				else: 'self refuse: ''nil as {1}'' version: version'
				to: lines.
			self
				addWriting: (each writeExpressionOn: 'aWriter')
				of: each
				in: aStructType versions
				to: lines ].
	lines add: 'self writeTagsOn: aWriter version: version'.
	aGeneratedClass
		addMethod: #writeOn:version:
		in: 'writing'
		source: (self method: 'writeOn: aWriter version: version' lines: lines)
]

{ #category : 'statements' }
KafkaCodeGenerator >> answer: anObject for: aSelector [

	^ self method: aSelector lines: { ('^ ' , anObject printString) }
]

{ #category : 'messages' }
KafkaCodeGenerator >> classForMessage: aMessageType [

	| class |
	class := KafkaGeneratedClass
		         named: aMessageType className
		         superclass: (self superclassFor: aMessageType)
		         slots: (aMessageType fields collect: [ :each | each variableName ])
		         tag: (self tagFor: aMessageType).
	class comment: (self commentForMessage: aMessageType).
	self addVersionsOf: aMessageType to: class.
	aMessageType isRequest ifTrue: [ self addRequest: aMessageType to: class ].
	self addFieldsOf: aMessageType to: class.
	^ class
]

{ #category : 'messages' }
KafkaCodeGenerator >> classForStruct: aStructType [

	| class |
	class := KafkaGeneratedClass
		         named: aStructType className
		         superclass: 'KafkaStruct'
		         slots: (aStructType fields collect: [ :each | each variableName ])
		         tag: (self tagFor: aStructType message).
	class comment: (self commentForStruct: aStructType).
	self addFieldsOf: aStructType to: class.
	^ class
]

{ #category : 'accessing' }
KafkaCodeGenerator >> classes [
	"All that I want in the package, in an order that does not change."

	^ OrderedCollection streamContents: [ :stream |
			  stream nextPut: self errorTable.
			  descriptions messages do: [ :message |
					  stream nextPut: (self classForMessage: message).
					  message structs do: [ :struct | stream nextPut: (self classForStruct: struct) ] ] ]
]

{ #category : 'private' }
KafkaCodeGenerator >> classesBesides: classes [
	"The classes of the package that nothing describes."

	| names |
	names := classes collect: [ :each | each name ] as: Set.
	^ ((self class packageOrganizer packageNamed: KafkaGeneratedClass packageName ifAbsent: [ ^ #(  ) ]) definedClasses reject: [
		   :each | names includes: each name asString ]) asArray
]

{ #category : 'comments' }
KafkaCodeGenerator >> commentForMessage: aMessageType [

	^ String streamContents: [ :stream |
			  stream
				  nextPutAll: ('I am the message {1} of Apache Kafka, in the versions {2}.' format: {
								   aMessageType name.
								   aMessageType versions });
				  cr;
				  cr;
				  nextPutAll: '```';
				  cr;
				  nextPutAll: ('bytes := {1} new bytesInVersion: {2}.' format: {
								   aMessageType className.
								   aMessageType versions last });
				  cr;
				  nextPutAll: ('{1} fromBytes: bytes version: {2}' format: {
								   aMessageType className.
								   aMessageType versions last });
				  cr;
				  nextPutAll: '```';
				  cr;
				  cr;
				  nextPutAll:
					  ('KafkaCodeGenerator wrote me from protocol/messages/{1}.json. Do not change me by hand.' format: { aMessageType name }) ]
]

{ #category : 'comments' }
KafkaCodeGenerator >> commentForStruct: aStructType [

	^ String streamContents: [ :stream |
			  stream
				  nextPutAll: ('I am the part {1} of {2}. Its comment has an example.' format: {
								   aStructType name.
								   aStructType message className });
				  cr;
				  cr;
				  nextPutAll:
					  ('KafkaCodeGenerator wrote me from protocol/messages/{1}.json. Do not change me by hand.' format:
							   { aStructType message name }) ]
]

{ #category : 'accessing' }
KafkaCodeGenerator >> descriptions [

	^ descriptions
]

{ #category : 'accessing' }
KafkaCodeGenerator >> descriptions: aKafkaDescriptions [

	descriptions := aKafkaDescriptions
]

{ #category : 'comparing' }
KafkaCodeGenerator >> differences [
	"A sentence for each place where the image is not what I would write."

	| classes |
	classes := self classes.
	^ (classes flatCollect: [ :each | each differences ])
	  , ((self classesBesides: classes) collect: [ :each | each name , ' is not generated' ])
]

{ #category : 'errors' }
KafkaCodeGenerator >> errorTable [

	| class |
	class := KafkaGeneratedClass
		         named: 'KafkaErrorTable'
		         superclass: 'Object'
		         slots: #(  )
		         tag: 'Errors'.
	class
		comment: 'I am the list of the errors that a broker of Apache Kafka 4.4.0 can answer.

```
KafkaErrorTable rows first "=> #(-1 ''UNKNOWN_SERVER_ERROR'' ...)"
```

KafkaCodeGenerator wrote me from protocol/errors.json. Do not change me by hand.' withInternalLineEndings;
		addClassMethod: #rows in: 'accessing' source: (String streamContents: [ :stream |
						 stream
							 nextPutAll: 'rows';
							 cr;
							 tab;
							 nextPutAll:
								 '"For each error: the code, the name, the message, whether the same request can be tried again, and whether the metadata must be asked for again before."';
							 cr;
							 cr;
							 tab;
							 nextPutAll: '^ #('.
						 descriptions errors do: [ :each |
								 stream
									 cr;
									 tab: 2;
									 nextPutAll: '#( ';
									 print: (each at: 'code');
									 space;
									 print: (each at: 'name');
									 space;
									 print: (each at: 'message');
									 space;
									 print: (each at: 'retriable');
									 space;
									 print: (each at: 'staleMetadata');
									 nextPutAll: ' )' ].
						 stream nextPutAll: ' )' ]).
	^ class
]

{ #category : 'operations' }
KafkaCodeGenerator >> install [

	| classes |
	classes := self classes.
	self refuseDoubleNames: classes.
	classes do: [ :each | each installDefinition ].
	classes do: [ :each | each installMethods ].
	(self classesBesides: classes) do: [ :each | each removeFromSystem ]
]

{ #category : 'statements' }
KafkaCodeGenerator >> method: aPattern lines: lines [
	"The source of a method, from its statements."

	^ String streamContents: [ :stream |
			  stream
				  nextPutAll: aPattern;
				  cr;
				  cr;
				  tab.
			  lines do: [ :each | stream nextPutAll: each ] separatedBy: [
					  stream
						  nextPut: $.;
						  cr;
						  tab ] ]
]

{ #category : 'statements' }
KafkaCodeGenerator >> readingOf: aField [

	^ '{1} := {2}' format: {
			  aField variableName.
			  aField readExpression }
]

{ #category : 'private' }
KafkaCodeGenerator >> refuseDoubleNames: classes [

	(classes collect: [ :each | each name ] as: Bag) valuesAndCounts keysAndValuesDo: [ :name :count |
		count = 1 ifFalse: [ self error: 'Two structures want the name ' , name ] ]
]

{ #category : 'messages' }
KafkaCodeGenerator >> superclassFor: aMessageType [

	aMessageType isRequest ifTrue: [ ^ 'KafkaRequest' ].
	^ aMessageType isResponse
		  ifTrue: [ 'KafkaResponse' ]
		  ifFalse: [ 'KafkaMessage' ]
]

{ #category : 'messages' }
KafkaCodeGenerator >> tagFor: aMessageType [
	"A request and its response are together."

	aMessageType apiKey ifNil: [ ^ 'Shared' ].
	^ (aMessageType name withoutSuffix: 'Request') withoutSuffix: 'Response'
]

{ #category : 'statements' }
KafkaCodeGenerator >> tagReadingOf: aField in: aRange [

	| test |
	test := 'tag = ' , aField tag printString.
	(aField versions conditionWithin: aRange) ifNotNil: [ :condition |
			test := '({1} and: [ {2} ])' format: {
					        test.
					        condition } ].
	^ String streamContents: [ :stream |
			  stream
				  nextPutAll: test;
				  nextPutAll: ' ifTrue: [';
				  cr;
				  tab: 2;
				  nextPutAll: (self readingOf: aField);
				  nextPut: $.;
				  cr;
				  tab: 2;
				  nextPutAll: '^ true ]' ]
]
