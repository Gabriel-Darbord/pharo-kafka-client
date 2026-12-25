"
I am the superclass of whole messages: the requests, the answers, and what they carry.

```
bytes := (KafkaMetadataRequest new topics: #(  ); yourself) bytesInVersion: 13.
KafkaMetadataRequest fromBytes: bytes version: 13
```

The class side knows the versions: #oldestVersion, #newestVersion and #isFlexible:.
"
Class {
	#name : 'KafkaMessage',
	#superclass : 'KafkaStruct',
	#category : 'Kafka-Protocol-Bytes',
	#package : 'Kafka-Protocol',
	#tag : 'Bytes'
}

{ #category : 'instance creation' }
KafkaMessage class >> fromBytes: aByteArray version: version [
	"The message must fill all the bytes."

	| reader message |
	reader := KafkaReader on: aByteArray.
	message := self readAllFrom: reader version: version.
	reader atEnd ifFalse: [
			reader damaged: ('{1} bytes are left after {2} in version {3}' format: {
						 reader remaining.
						 self name.
						 version }) ].
	^ message
]

{ #category : 'versions' }
KafkaMessage class >> isFlexible: version [
	"Whether this version has tagged fields and lengths with a variable size."

	^ self oldestFlexibleVersion ifNil: [ false ] ifNotNil: [ :oldest | version >= oldest ]
]

{ #category : 'versions' }
KafkaMessage class >> newestVersion [

	^ self subclassResponsibility
]

{ #category : 'versions' }
KafkaMessage class >> oldestFlexibleVersion [
	"nil when no version is flexible."

	^ self subclassResponsibility
]

{ #category : 'versions' }
KafkaMessage class >> oldestVersion [

	^ self subclassResponsibility
]

{ #category : 'instance creation' }
KafkaMessage class >> readAllFrom: aReader version: version [
	"Chooses the form of the version before it reads."

	aReader flexible: (self isFlexible: version).
	^ self readFrom: aReader version: version
]

{ #category : 'writing' }
KafkaMessage >> bytesInVersion: version [

	| writer |
	writer := KafkaWriter new.
	self writeAllOn: writer version: version.
	^ writer contents
]

{ #category : 'writing' }
KafkaMessage >> writeAllOn: aWriter version: version [
	"Chooses the form of the version before it writes."

	aWriter flexible: (self class isFlexible: version).
	self writeOn: aWriter version: version
]
