"
I am a class as KafkaCodeGenerator wants it: its definition, and the source of its methods.

I can be put into the image with #install. #differences says where the class of the image is not what I say.

```
class := (KafkaCodeGenerator in: 'protocol' asFileReference) classes first.
class differences ""=> an empty array""
```

- methods: arrays with the side (#instance or #class), the protocol, the selector and the source.
"
Class {
	#name : 'KafkaGeneratedClass',
	#superclass : 'Object',
	#instVars : [
		'name',
		'superclassName',
		'slots',
		'tag',
		'comment',
		'methods'
	],
	#category : 'Kafka-Generator-Code',
	#package : 'Kafka-Generator',
	#tag : 'Code'
}

{ #category : 'instance creation' }
KafkaGeneratedClass class >> named: aString superclass: anotherString slots: names tag: aTag [

	^ self new
		  setName: aString
		  superclass: anotherString
		  slots: names
		  tag: aTag;
		  yourself
]

{ #category : 'instance creation' }
KafkaGeneratedClass class >> packageName [
	"The package that holds all the generated classes, and nothing else."

	^ 'Kafka-Messages'
]

{ #category : 'adding' }
KafkaGeneratedClass >> addClassMethod: aSelector in: aProtocol source: aString [

	methods add: {
			#class.
			aProtocol.
			aSelector asSymbol.
			aString }
]

{ #category : 'adding' }
KafkaGeneratedClass >> addMethod: aSelector in: aProtocol source: aString [

	methods add: {
			#instance.
			aProtocol.
			aSelector asSymbol.
			aString }
]

{ #category : 'accessing' }
KafkaGeneratedClass >> comment: aString [

	comment := aString
]

{ #category : 'comparing' }
KafkaGeneratedClass >> differences [
	"A sentence for each place where the class of the image is not what I say."

	| class |
	class := self loadedClass ifNil: [ ^ { (name , ' is not in the image') } ].
	^ Array streamContents: [ :stream |
			  (class superclass name = superclassName and: [ class slotNames asArray = slots ]) ifFalse: [
				  stream nextPut: name , ' has another definition' ].
			  class comment withInternalLineEndings = comment withInternalLineEndings ifFalse: [
				  stream nextPut: name , ' has another comment' ].
			  methods reject: [ :each | self isInstalled: each ] thenDo: [ :each |
					  stream nextPut: ('{1} has another method {2}' format: {
								   name.
								   each third }) ].
			  self otherMethods do: [ :each |
					  stream nextPut: ('{1} has a method that is not generated: {2}' format: {
								   name.
								   each selector }) ] ]
]

{ #category : 'initialization' }
KafkaGeneratedClass >> initialize [

	super initialize.
	comment := ''.
	methods := OrderedCollection new
]

{ #category : 'operations' }
KafkaGeneratedClass >> installDefinition [
	"Without the methods, so that they can name classes that come later."

	| class |
	(((self class environment at: superclassName asSymbol) << name asSymbol)
		 slots: slots;
		 tag: tag;
		 package: self class packageName) install.
	class := self loadedClass.
	class comment = comment ifFalse: [ class comment: comment ]
]

{ #category : 'operations' }
KafkaGeneratedClass >> installMethods [
	"Only what differs is compiled. What I do not have is removed."

	self removeOtherMethods.
	methods do: [ :each |
			| side |
			side := self sideNamed: each first.
			(self isInstalled: each) ifFalse: [ side compile: each fourth classified: each second ] ]
]

{ #category : 'private' }
KafkaGeneratedClass >> isInstalled: aMethodRow [

	^ (self sideNamed: aMethodRow first)
		  compiledMethodAt: aMethodRow third
		  ifPresent: [ :method |
				  method protocolName = aMethodRow second and: [
					  method sourceCode withInternalLineEndings = aMethodRow fourth withInternalLineEndings ] ]
		  ifAbsent: [ false ]
]

{ #category : 'accessing' }
KafkaGeneratedClass >> loadedClass [

	^ self class environment classNamed: name
]

{ #category : 'accessing' }
KafkaGeneratedClass >> methods [

	^ methods
]

{ #category : 'accessing' }
KafkaGeneratedClass >> name [

	^ name
]

{ #category : 'private' }
KafkaGeneratedClass >> otherMethods [
	"The methods of the image that I do not have."

	^ {
		  self loadedClass.
		  self loadedClass class } flatCollect: [ :side |
			  side methods reject: [ :method |
				  methods anySatisfy: [ :each | each third = method selector and: [ (self sideNamed: each first) = side ] ] ] ]
]

{ #category : 'private' }
KafkaGeneratedClass >> removeOtherMethods [

	self otherMethods do: [ :each | each removeFromSystem ]
]

{ #category : 'initialization' }
KafkaGeneratedClass >> setName: aString superclass: anotherString slots: names tag: aTag [

	name := aString.
	superclassName := anotherString.
	slots := names collect: [ :each | each asSymbol ] as: Array.
	tag := aTag
]

{ #category : 'private' }
KafkaGeneratedClass >> sideNamed: aSymbol [

	^ aSymbol = #class
		  ifTrue: [ self loadedClass class ]
		  ifFalse: [ self loadedClass ]
]
