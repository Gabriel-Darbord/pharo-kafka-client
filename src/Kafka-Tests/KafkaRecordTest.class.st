Class {
	#name : 'KafkaRecordTest',
	#superclass : 'TestCase',
	#category : 'Kafka-Tests-Records',
	#package : 'Kafka-Tests',
	#tag : 'Records'
}

{ #category : 'tests' }
KafkaRecordTest >> testHeaders [

	| record |
	record := KafkaRecord to: 'a' value: 'hello'.
	record
		headerAt: 'x' put: 'one' utf8Encoded;
		headerAt: 'x' put: 'two' utf8Encoded.
	self assert: record headers size equals: 2.
	self assert: (record headerStringAt: 'x') equals: 'two'.
	self assert: (record headerStringAt: 'y') isNil.
	self assert: (record headerAt: 'y' ifAbsent: [ 3 ]) equals: 3
]

{ #category : 'tests' }
KafkaRecordTest >> testNow [

	self assert: (KafkaRecord now - (DateAndTime now asUTC - DateAndTime unixEpoch) asMilliSeconds) abs < 1000
]

{ #category : 'tests' }
KafkaRecordTest >> testPrint [

	| record |
	record := KafkaRecord new.
	record
		topic: 'a';
		partition: 2;
		offset: 7.
	self assert: record printString equals: 'record 7 of a-2'
]

{ #category : 'tests' }
KafkaRecordTest >> testText [

	| record |
	record := KafkaRecord new.
	record key: 'né' utf8Encoded.
	self assert: record keyString equals: 'né'.
	self assert: record valueString isNil
]

{ #category : 'tests' }
KafkaRecordTest >> testTime [

	| record time |
	record := KafkaRecord new.
	self assert: record time isNil.
	time := DateAndTime
		        year: 2026
		        month: 12
		        day: 24
		        hour: 18
		        minute: 30
		        second: 5
		        offset: 1 hour.
	record time: time.
	self assert: record timestamp equals: 1798133405000.
	self assert: record time equals: time
]
