"
I am one record of a topic.

To write one with more than a key and a value:

```
record := KafkaRecord to: 'greetings' value: 'hello'.
record key: 'pharo'; headerAt: 'language' put: 'en'.
producer sendRecord: record
```

A record that was read has its #topic, #partition, #offset and #timestamp. Its key, its value and the values of its headers are bytes, and #valueString decodes them as UTF-8.

- partition: a number from 0. When I am written, nil lets the producer choose;
- timestamp: milliseconds since 1970, or nil for the time when I am sent. #time answers it as a DateAndTime;
- hasBrokerTime: whether the broker gave the timestamp, instead of the one that wrote me;
- key, value: nil is allowed for both;
- headers: associations from a name to a value. A name can come several times.
"
Class {
	#name : 'KafkaRecord',
	#superclass : 'Object',
	#instVars : [
		'topic',
		'partition',
		'offset',
		'timestamp',
		'hasBrokerTime',
		'key',
		'value',
		'headers'
	],
	#category : 'Kafka-Records',
	#package : 'Kafka',
	#tag : 'Records'
}

{ #category : 'accessing' }
KafkaRecord class >> now [
	"Milliseconds since 1970, in UTC."

	^ Time primUTCMicrosecondsClock // 1000 - 2177452800000
]

{ #category : 'instance creation' }
KafkaRecord class >> to: aTopicName value: anObject [

	^ self new
		  topic: aTopicName;
		  value: anObject;
		  yourself
]

{ #category : 'accessing' }
KafkaRecord >> hasBrokerTime [

	^ hasBrokerTime
]

{ #category : 'accessing' }
KafkaRecord >> hasBrokerTime: aBoolean [

	hasBrokerTime := aBoolean
]

{ #category : 'headers' }
KafkaRecord >> headerAt: aString ifAbsent: aBlock [
	"The last one with this name."

	headers reverseDo: [ :each | each key = aString ifTrue: [ ^ each value ] ].
	^ aBlock value
]

{ #category : 'headers' }
KafkaRecord >> headerAt: aString put: anObject [
	"Adds one, also when there is one with the same name."

	headers := headers copyWith: aString -> anObject.
	^ anObject
]

{ #category : 'headers' }
KafkaRecord >> headerStringAt: aString [
	"The last one with this name, nil when there is none."

	^ (self headerAt: aString ifAbsent: [ nil ]) ifNotNil: [ :bytes | bytes utf8Decoded ]
]

{ #category : 'headers' }
KafkaRecord >> headers [

	^ headers
]

{ #category : 'headers' }
KafkaRecord >> headers: associations [

	headers := associations
]

{ #category : 'initialization' }
KafkaRecord >> initialize [

	super initialize.
	headers := #(  ).
	hasBrokerTime := false
]

{ #category : 'accessing' }
KafkaRecord >> key [

	^ key
]

{ #category : 'accessing' }
KafkaRecord >> key: anObject [

	key := anObject
]

{ #category : 'accessing - text' }
KafkaRecord >> keyString [
	"nil stays nil."

	^ key ifNotNil: [ key utf8Decoded ]
]

{ #category : 'accessing' }
KafkaRecord >> offset [
	"nil when I was not read from a topic."

	^ offset
]

{ #category : 'accessing' }
KafkaRecord >> offset: anInteger [

	offset := anInteger
]

{ #category : 'accessing' }
KafkaRecord >> partition [

	^ partition
]

{ #category : 'accessing' }
KafkaRecord >> partition: anIntegerOrNil [

	partition := anIntegerOrNil
]

{ #category : 'printing' }
KafkaRecord >> printOn: aStream [

	aStream nextPutAll: 'record'.
	offset ifNotNil: [
			aStream
				space;
				print: offset ].
	topic ifNotNil: [
			aStream
				nextPutAll: ' of ';
				nextPutAll: topic ].
	partition ifNotNil: [
			aStream
				nextPut: $-;
				print: partition ]
]

{ #category : 'accessing' }
KafkaRecord >> time [

	^ timestamp ifNotNil: [ DateAndTime unixEpoch + (Duration milliSeconds: timestamp) ]
]

{ #category : 'accessing' }
KafkaRecord >> time: aDateAndTime [

	timestamp := (aDateAndTime - DateAndTime unixEpoch) asMilliSeconds
]

{ #category : 'accessing' }
KafkaRecord >> timestamp [
	"Milliseconds since 1970, in UTC."

	^ timestamp
]

{ #category : 'accessing' }
KafkaRecord >> timestamp: anIntegerOrNil [

	timestamp := anIntegerOrNil
]

{ #category : 'accessing' }
KafkaRecord >> topic [

	^ topic
]

{ #category : 'accessing' }
KafkaRecord >> topic: aString [

	topic := aString
]

{ #category : 'accessing' }
KafkaRecord >> value [

	^ value
]

{ #category : 'accessing' }
KafkaRecord >> value: anObject [

	value := anObject
]

{ #category : 'accessing - text' }
KafkaRecord >> valueString [
	"nil stays nil."

	^ value ifNotNil: [ value utf8Decoded ]
]
