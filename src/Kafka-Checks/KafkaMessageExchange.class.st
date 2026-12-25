"
I compare the generated messages with those of the Java client. Each side writes a file with random messages, and the other side reads it: one JSON object on each line, with the name of the message, its version, its value in the JSON form of Apache Kafka, the tagged fields that nobody knows, and the bytes.

```
exchange := KafkaMessageExchange on: (KafkaDescriptions in: 'protocol' asFileReference).
exchange write: 200 to: 'pharo.jsonl' asFileReference seed: 1.
exchange check: 'java.jsonl' asFileReference.
exchange problems
```

- problems: from a sentence to the first line that has it.
"
Class {
	#name : 'KafkaMessageExchange',
	#superclass : 'Object',
	#instVars : [
		'descriptions',
		'problems',
		'lines'
	],
	#category : 'Kafka-Checks-Messages',
	#package : 'Kafka-Checks',
	#tag : 'Messages'
}

{ #category : 'instance creation' }
KafkaMessageExchange class >> on: aKafkaDescriptions [

	^ self new descriptions: aKafkaDescriptions
]

{ #category : 'operations' }
KafkaMessageExchange >> check: aFileReference [

	aFileReference readStreamDo: [ :stream |
			[ stream atEnd ] whileFalse: [
					| line |
					line := stream nextLine.
					lines := lines + 1.
					(self problemOf: (STONJSON fromString: line)) ifNotNil: [ :problem | problems at: problem ifAbsentPut: [ line ] ] ] ]
]

{ #category : 'accessing' }
KafkaMessageExchange >> descriptions: aKafkaDescriptions [

	descriptions := aKafkaDescriptions
]

{ #category : 'initialization' }
KafkaMessageExchange >> initialize [

	super initialize.
	problems := OrderedDictionary new.
	lines := 0
]

{ #category : 'private' }
KafkaMessageExchange >> lineFor: aMessageType version: version from: values [

	| struct unknown |
	struct := aMessageType randomFrom: values version: version.
	unknown := ((aMessageType flexibleVersions includes: version) and: [ values onceIn: 4 ])
		           ifTrue: [ (1000 to: 999 + (values upTo: 3)) collect: [ :tag | tag -> values bytes ] ]
		           ifFalse: [ #(  ) ].
	struct unknownTaggedFields: unknown.
	^ OrderedDictionary new
		  at: #message put: aMessageType name;
		  at: #version put: version;
		  at: #value put: (aMessageType jsonFor: struct version: version);
		  at: #unknown put: (unknown collect: [ :each |
						   {
							   each key.
							   each value base64Encoded } ]);
		  at: #bytes put: (struct bytesInVersion: version) base64Encoded;
		  yourself
]

{ #category : 'accessing' }
KafkaMessageExchange >> lines [
	"How many lines I have checked."

	^ lines
]

{ #category : 'private' }
KafkaMessageExchange >> problemOf: aDictionary [
	"nil when the line is right."

	| type version bytes expected actual where |
	type := descriptions messageNamed: (aDictionary at: 'message').
	version := aDictionary at: 'version'.
	where := '{1} version {2}: ' format: {
			         type name.
			         version }.
	bytes := (aDictionary at: 'bytes') base64Decoded.
	expected := type fromJson: (aDictionary at: 'value') version: version.
	expected unknownTaggedFields: ((aDictionary at: 'unknown') collect: [ :each | each first -> each second base64Decoded ]).
	actual := [ type loadedClass fromBytes: bytes version: version ]
		          on: KafkaError
		          do: [ :error |
				          ^ '{1}Pharo cannot read it, {2}' format: {
						            where.
						            error messageText } ].
	actual = expected ifFalse: [ ^ where , 'Pharo reads another value' ].
	^ (actual bytesInVersion: version) = bytes ifFalse: [ where , 'Pharo writes other bytes' ]
]

{ #category : 'accessing' }
KafkaMessageExchange >> problems [

	^ problems
]

{ #category : 'operations' }
KafkaMessageExchange >> write: count to: aFileReference seed: anInteger [
	"So many random values of each message in each version."

	| values |
	values := KafkaRandomValues seed: anInteger.
	aFileReference ensureDelete.
	aFileReference writeStreamDo: [ :stream |
			descriptions messages do: [ :message |
					message versions do: [ :version |
							count timesRepeat: [
									STONJSON put: (self lineFor: message version: version from: values) onStream: stream.
									stream lf ] ] ] ]
]
