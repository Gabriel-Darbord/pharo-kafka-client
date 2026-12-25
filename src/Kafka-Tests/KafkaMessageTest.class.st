"
I test the generated messages: versions, tagged fields, values that have no place in a version.
"
Class {
	#name : 'KafkaMessageTest',
	#superclass : 'TestCase',
	#category : 'Kafka-Tests-Protocol',
	#package : 'Kafka-Tests',
	#tag : 'Protocol'
}

{ #category : 'helpers' }
KafkaMessageTest >> messageClasses [

	^ KafkaMessage allSubclasses select: [ :each | each package name = 'Kafka-Messages' ]
]

{ #category : 'tests' }
KafkaMessageTest >> testBytesThatAreLeftAreAnError [

	self
		should: [ KafkaApiVersionsRequest fromBytes: #[ 1 ] version: 0 ]
		raise: KafkaDamagedData
		whoseDescriptionIncludes: '1 bytes are left after KafkaApiVersionsRequest'
		description: 'The error names the message'
]

{ #category : 'tests' }
KafkaMessageTest >> testEachMessageIsReadAsWrittenInEachVersion [

	self messageClasses do: [ :class |
			class oldestVersion to: class newestVersion do: [ :version |
					| message |
					message := class new.
					self assert: (class fromBytes: (message bytesInVersion: version) version: version) equals: message ] ]
]

{ #category : 'tests' }
KafkaMessageTest >> testEachRequestHasItsNumberAndItsResponse [

	KafkaRequest subclasses do: [ :each |
			self assert: (KafkaRequest withApiKey: each apiKey ifNone: [ nil ]) equals: each.
			self assert: (each responseClass inheritsFrom: KafkaResponse).
			self assert: each responseClass newestVersion equals: each newestVersion ]
]

{ #category : 'tests' }
KafkaMessageTest >> testIgnorableValueWithoutAPlaceIsLost [

	| request |
	request := KafkaFetchRequest new.
	request rackId: 'cellar'.
	self assert: (KafkaFetchRequest fromBytes: (request bytesInVersion: 4) version: 4) rackId equals: ''
]

{ #category : 'tests' }
KafkaMessageTest >> testNilIsRefusedInTheVersionsWithoutIt [

	| request |
	request := KafkaMetadataRequest new.
	request topics: nil.
	self assert: (KafkaMetadataRequest fromBytes: (request bytesInVersion: 1) version: 1) topics isNil.
	self should: [ request bytesInVersion: 0 ] raise: KafkaUnwritableValue.
	self should: [ KafkaMetadataRequest fromBytes: #[ 255 255 255 255 ] version: 0 ] raise: KafkaDamagedData
]

{ #category : 'tests' }
KafkaMessageTest >> testTaggedFieldIsWrittenOnlyWhenItIsNotTheDefault [

	| request empty |
	request := KafkaFetchRequest new.
	empty := (request bytesInVersion: 12) size.
	request clusterId: 'abc'.
	"The tag, the size, and the string with its own size."
	self assert: (request bytesInVersion: 12) size equals: empty + 1 + 1 + 4.
	self assert: (KafkaFetchRequest fromBytes: (request bytesInVersion: 12) version: 12) clusterId equals: 'abc'
]

{ #category : 'tests' }
KafkaMessageTest >> testUnknownTaggedFieldsAreKept [

	| request bytes read |
	request := KafkaFetchRequest new.
	request
		clusterId: 'abc';
		unknownTaggedFields: {
				(99 -> #[ 1 2 3 ]).
				(100 -> #[  ]) }.
	bytes := request bytesInVersion: 12.
	read := KafkaFetchRequest fromBytes: bytes version: 12.
	self assert: read unknownTaggedFields equals: {
			(99 -> #[ 1 2 3 ]).
			(100 -> #[  ]) }.
	self assert: read equals: request.
	self assert: (read bytesInVersion: 12) equals: bytes
]

{ #category : 'tests' }
KafkaMessageTest >> testValueWithoutAPlaceIsRefused [

	| request |
	request := KafkaFetchRequest new.
	request replicaId: 5.
	self
		should: [ request bytesInVersion: 15 ]
		raise: KafkaUnwritableValue
		whoseDescriptionIncludes: 'KafkaFetchRequest in version 15 has no place for replicaId'
		description: 'The value would be lost'.
	self deny: (request bytesInVersion: 14) isEmpty
]
