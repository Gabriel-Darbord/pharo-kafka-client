"
I measure how long the client takes to write records of 100 bytes and to read them again, and how much the memory of Pharo grows meanwhile. The program speed of checks/java does the same with the Java client.

```
(KafkaSpeedCheck on: 'localhost:9092' count: 1000000) run
```

- peak: the largest memory of the virtual machine, looked at every 5 milliseconds.
"
Class {
	#name : 'KafkaSpeedCheck',
	#superclass : 'Object',
	#instVars : [
		'address',
		'count',
		'peak'
	],
	#category : 'Kafka-Checks-Speed',
	#package : 'Kafka-Checks',
	#tag : 'Speed'
}

{ #category : 'instance creation' }
KafkaSpeedCheck class >> on: aString count: anInteger [

	^ self new
		  setAddress: aString count: anInteger;
		  yourself
]

{ #category : 'private' }
KafkaSpeedCheck >> measure: aBlock [

	| before watcher time |
	Smalltalk garbageCollect.
	before := peak := Smalltalk vm memorySize.
	watcher := [
		           [
			           peak := peak max: Smalltalk vm memorySize.
			           5 milliSeconds wait ] repeat ] forkAt: Processor activePriority + 1.
	time := [ aBlock timeToRun ] ensure: [ watcher terminate ].
	^ '{1} ms, {2} MB more' format: {
			  time asMilliSeconds rounded.
			  (peak - before / 1000000) rounded }
]

{ #category : 'private' }
KafkaSpeedCheck >> readFrom: aTopic [

	| consumer read |
	read := 0.
	consumer := KafkaConsumer on: address topics: { aTopic }.
	[ [ read < count ] whileTrue: [ read := read + (consumer poll: 10 seconds) size ] ] ensure: [ consumer close ]
]

{ #category : 'private' }
KafkaSpeedCheck >> round [

	| administration topic |
	administration := KafkaAdministration on: address.
	topic := 'speed-' , UUID new asString36.
	administration createTopic: topic partitions: 1.
	^ [
		  {
			  ('written' -> (self measure: [ self writeTo: topic ])).
			  ('read' -> (self measure: [ self readFrom: topic ])) } ] ensure: [
			  administration
				  deleteTopic: topic;
				  close ]
]

{ #category : 'operations' }
KafkaSpeedCheck >> run [
	"Three rounds, each with a new topic of one partition. Answer what each took, in words."

	^ (1 to: 3) collect: [ :each | self round ]
]

{ #category : 'initialization' }
KafkaSpeedCheck >> setAddress: aString count: anInteger [

	address := aString.
	count := anInteger
]

{ #category : 'private' }
KafkaSpeedCheck >> writeTo: aTopic [

	| producer value |
	value := ByteArray new: 100.
	producer := KafkaProducer on: address.
	[ count timesRepeat: [ producer send: value to: aTopic ] ] ensure: [ producer close ]
]
