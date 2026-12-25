"
I am a group of consumers, as the cluster described it.

```
group := administration groupNamed: 'readers'.
group members.
group places detect: [ :each | each delay > 1000 ] ifFound: [ :late | late member ].
group delay
```

I ask for my members and my places when they are first wanted, and then keep them. Ask the administration for me again to see what has changed.

- type: 'consumer' for the protocol of KIP-848, 'classic' for the older one. A cluster can also have groups of other types, which I do not look into. nil when the broker is too old to say;
- state: 'Stable', 'Empty' and others, as Apache Kafka writes them;
- members: the consumers that are in me now;
- places: how far I am in each partition that I have read or that a member has now.
"
Class {
	#name : 'KafkaGroup',
	#superclass : 'Object',
	#instVars : [
		'administration',
		'name',
		'type',
		'state',
		'members',
		'places'
	],
	#category : 'Kafka-Administration',
	#package : 'Kafka',
	#tag : 'Administration'
}

{ #category : 'instance creation' }
KafkaGroup class >> in: aKafkaAdministration [

	^ self new
		  setAdministration: aKafkaAdministration;
		  yourself
]

{ #category : 'accessing' }
KafkaGroup >> delay [
	"How many records my members still have to read, in the partitions where I have committed something."

	^ self places inject: 0 into: [ :sum :each | sum + (each delay ifNil: [ 0 ]) ]
]

{ #category : 'accessing' }
KafkaGroup >> members [
	"The KafkaGroupReaders that are in me now."

	members ifNil: [ self readMembers ].
	^ members
]

{ #category : 'accessing' }
KafkaGroup >> name [

	^ name
]

{ #category : 'accessing' }
KafkaGroup >> places [
	"One KafkaGroupPlace for each partition that I have read or that a member has now, sorted."

	places ifNil: [ self setPlaces: self readPlaces ].
	^ places
]

{ #category : 'printing' }
KafkaGroup >> printOn: aStream [

	aStream
		nextPutAll: 'group ';
		print: name.
	state ifNotNil: [
			aStream
				nextPutAll: ', ';
				nextPutAll: state ]
]

{ #category : 'reading' }
KafkaGroup >> readClassicGroup: aDescribedGroup [
	"Old brokers say of a group that does not exist that it is dead."

	aDescribedGroup groupState = 'Dead' ifTrue: [ KafkaServerError signalCode: 69 ].
	type := 'classic'.
	state := aDescribedGroup groupState.
	members := aDescribedGroup members collect: [ :each | KafkaGroupReader new readFromClassic: each ]
]

{ #category : 'reading' }
KafkaGroup >> readListed: aListedGroup [

	name := aListedGroup groupId.
	state := aListedGroup groupState.
	type := aListedGroup groupType ifEmpty: [ nil ]
]

{ #category : 'reading' }
KafkaGroup >> readMembers [
	"The broker says GROUP_ID_NOT_FOUND also for a group of the other type."

	[ self readNewGroup: (administration describeGroup: name) ]
		on: KafkaServerError
		do: [ :error |
				error code = 69 ifFalse: [ error pass ].
				self readClassicGroup: (administration describeClassicGroup: name) ]
]

{ #category : 'reading' }
KafkaGroup >> readNewGroup: aDescribedGroup [

	type := 'consumer'.
	state := aDescribedGroup groupState.
	members := aDescribedGroup members collect: [ :each | KafkaGroupReader new readFrom: each ]
]

{ #category : 'reading' }
KafkaGroup >> readPlaces [

	| readers offsets partitions ends |
	readers := Dictionary new.
	self members do: [ :member | member partitions do: [ :each | readers at: each put: member ] ].
	offsets := administration offsetsOfGroup: name.
	partitions := (offsets keys , readers keys) asSet sorted: #key ascending , #value ascending.
	ends := administration endOf: partitions.
	^ partitions collect: [ :each |
			  KafkaGroupPlace
				  partition: each
				  offset: (offsets at: each ifAbsent: [ nil ])
				  end: (ends at: each)
				  member: (readers at: each ifAbsent: [ nil ]) ]
]

{ #category : 'initialization' }
KafkaGroup >> setAdministration: aKafkaAdministration [

	administration := aKafkaAdministration
]

{ #category : 'initialization' }
KafkaGroup >> setName: aString [

	name := aString
]

{ #category : 'initialization' }
KafkaGroup >> setPlaces: someKafkaGroupPlaces [

	places := someKafkaGroupPlaces
]

{ #category : 'accessing' }
KafkaGroup >> state [
	"'Stable', 'Empty', and others that Apache Kafka has."

	^ state
]

{ #category : 'accessing' }
KafkaGroup >> type [
	"'consumer' or 'classic', or another one that I do not look into. nil when the broker is too old to say."

	^ type
]
