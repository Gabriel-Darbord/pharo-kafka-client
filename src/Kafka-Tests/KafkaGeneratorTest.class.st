"
I test the generator, and that the generated classes of the repository are what it writes.
"
Class {
	#name : 'KafkaGeneratorTest',
	#superclass : 'TestCase',
	#category : 'Kafka-Tests-Protocol',
	#package : 'Kafka-Tests',
	#tag : 'Protocol'
}

{ #category : 'helpers' }
KafkaGeneratorTest >> message: aString [

	^ KafkaMessageType fromDescription: (STONJSON fromString: aString)
]

{ #category : 'helpers' }
KafkaGeneratorTest >> range: aString [

	^ KafkaVersionRange fromString: aString
]

{ #category : 'helpers' }
KafkaGeneratorTest >> sourceOf: aSelector for: aMessageType [

	| class |
	class := (KafkaCodeGenerator new descriptions: nil) classForMessage: aMessageType.
	^ (class methods detect: [ :each | each third = aSelector ]) fourth
]

{ #category : 'tests' }
KafkaGeneratorTest >> testConditions [

	| all |
	all := self range: '2-9'.
	self assert: ((self range: '0+') conditionWithin: all) isNil.
	self assert: ((self range: '2-9') conditionWithin: all) isNil.
	self assert: ((self range: '5+') conditionWithin: all) equals: 'version >= 5'.
	self assert: ((self range: '0-5') conditionWithin: all) equals: 'version <= 5'.
	self assert: ((self range: '4-5') conditionWithin: all) equals: '(version between: 4 and: 5)'
]

{ #category : 'tests' }
KafkaGeneratorTest >> testFieldOfSomeVersions [

	| type |
	type := self message: '{"type":"request","name":"AskRequest","apiKey":7,"validVersions":"0-4","flexibleVersions":"3+","fields":[
{"name":"Old","type":"int32","versions":"0-1","default":"0x7f"},{"name":"New","type":"[]string","versions":"2+","ignorable":true}]}'.
	self assert: (self sourceOf: #readFrom:version: for: type) equals: 'readFrom: aReader version: version

	version <= 1 ifTrue: [ old := aReader int32 ].
	version >= 2 ifTrue: [ new := aReader arrayOf: [ aReader string ] ].
	self readTagsFrom: aReader version: version' withInternalLineEndings.
	self assert: (self sourceOf: #writeOn:version: for: type) equals: 'writeOn: aWriter version: version

	version <= 1
		ifTrue: [ aWriter int32: old ]
		ifFalse: [ old = 16r7F ifFalse: [ self refuse: ''old'' version: version ] ].
	version >= 2 ifTrue: [ aWriter array: new do: [ :each | aWriter string: each ] ].
	self writeTagsOn: aWriter version: version' withInternalLineEndings
]

{ #category : 'tests' }
KafkaGeneratorTest >> testGeneratedClassesAreWhatTheGeneratorWrites [
	"When this fails, somebody changed a generated class by hand, or the generator without using it."

	self assertEmpty: KafkaCodeGenerator ofRepository differences
]

{ #category : 'tests' }
KafkaGeneratorTest >> testJavaAndPharoAgreeOnTheSamples [
	"One value of each message in each version, written by the Java client."

	| exchange |
	exchange := KafkaMessageExchange on: KafkaDescriptions ofRepository.
	exchange check: (KafkaRepository fileAt: #( 'checks' 'samples' 'messages.jsonl' )).
	self assertEmpty: exchange problems.
	self assert: exchange lines > 300
]

{ #category : 'tests' }
KafkaGeneratorTest >> testNamesOfStructures [

	| type |
	type := self message:
		        '{"type":"response","name":"FetchResponse","apiKey":1,"validVersions":"0","flexibleVersions":"none","fields":[],"commonStructs":[
{"name":"FetchTopic","versions":"0+","fields":[]},{"name":"FetchableTopicResponse","versions":"0+","fields":[]},
{"name":"FetchResponsePartition","versions":"0+","fields":[]},{"name":"SnapshotId","versions":"0+","fields":[]}]}'.
	self
		assert: (type structs collect: [ :each | each className ] as: Array)
		equals:
		#( 'KafkaFetchResponseTopic' 'KafkaFetchResponseFetchableTopic' 'KafkaFetchResponsePartition' 'KafkaFetchResponseSnapshotId' )
]

{ #category : 'tests' }
KafkaGeneratorTest >> testRanges [

	self assert: ((self range: '3-5') includes: 5).
	self deny: ((self range: '3-5') includes: 6).
	self assert: ((self range: '3+') includes: 60).
	self assert: ((self range: '3') includes: 3).
	self assertEmpty: (self range: 'none').
	self assert: ((self range: '3+') & (self range: '0-7')) printString equals: '3-7'.
	self assertEmpty: (self range: '0-2') & (self range: '5+').
	self assert: ((self range: '0-9') covers: (self range: '2-9')).
	self deny: ((self range: '0-9') covers: (self range: '2+'))
]
