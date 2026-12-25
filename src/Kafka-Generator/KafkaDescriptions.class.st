"
I read the descriptions of Apache Kafka that this repository keeps: one file for each message in protocol/messages, and the errors of a broker in protocol/errors.json.

```
descriptions := KafkaDescriptions in: 'protocol' asFileReference.
descriptions messages size.
descriptions errors first
```

The files of the messages are JSON with comments, on lines of their own.
"
Class {
	#name : 'KafkaDescriptions',
	#superclass : 'Object',
	#instVars : [
		'directory',
		'messages'
	],
	#category : 'Kafka-Generator-Descriptions',
	#package : 'Kafka-Generator',
	#tag : 'Descriptions'
}

{ #category : 'instance creation' }
KafkaDescriptions class >> in: aFileReference [

	^ self new directory: aFileReference
]

{ #category : 'instance creation' }
KafkaDescriptions class >> ofRepository [

	^ self in: (KafkaRepository fileAt: #( 'protocol' ))
]

{ #category : 'accessing' }
KafkaDescriptions >> directory: aFileReference [

	directory := aFileReference
]

{ #category : 'accessing' }
KafkaDescriptions >> errors [
	"A dictionary for each error."

	^ STONJSON fromString: (directory / 'errors.json') contents
]

{ #category : 'accessing' }
KafkaDescriptions >> messageNamed: aString [

	^ self messages detect: [ :each | each name = aString ]
]

{ #category : 'accessing' }
KafkaDescriptions >> messages [
	"Sorted by the name."

	^ messages ifNil: [
			  messages := (directory / 'messages' allChildrenMatching: '*.json') asArray collect: [ :each |
				              KafkaMessageType fromDescription: (STONJSON fromString: (self withoutComments: each contents)) ].
			  messages sort: [ :one :other | one name <= other name ] ]
]

{ #category : 'private' }
KafkaDescriptions >> withoutComments: aString [

	^ String streamContents: [ :stream |
			  aString linesDo: [ :line |
					  (line trimLeft beginsWith: '//') ifFalse: [
							  stream
								  nextPutAll: line;
								  cr ] ] ]
]
