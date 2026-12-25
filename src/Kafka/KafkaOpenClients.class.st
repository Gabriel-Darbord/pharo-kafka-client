"
I know the producers and consumers that work, and close them when Pharo quits.

```
KafkaOpenClients clients
```

- When Pharo quits, producers send what they have, consumers commit and leave their groups, and all are closed. Together they have #timeLimit for it.
- When the image is saved and goes on, nothing happens to them.
- When a saved image is started, those that worked while it was saved are closed there. Otherwise a record that waited in a producer could be sent twice: by the image that was saved, and by the one that was started.
"
Class {
	#name : 'KafkaOpenClients',
	#superclass : 'Object',
	#classInstVars : [
		'clients',
		'guard'
	],
	#category : 'Kafka-Connections',
	#package : 'Kafka',
	#tag : 'Connections'
}

{ #category : 'adding' }
KafkaOpenClients class >> add: aClient [

	guard critical: [ clients add: aClient ]
]

{ #category : 'accessing' }
KafkaOpenClients class >> clients [

	^ guard critical: [ clients asArray ]
]

{ #category : 'closing' }
KafkaOpenClients class >> close: someClients within: aDuration [
	"Consumers first: a block that still has a record can send something. What they have sent until now leaves before they commit."

	| end last |
	end := Time millisecondClockValue + aDuration asMilliSeconds.
	last := someClients select: [ :each | each closesLast ].
	someClients do: [ :each | self try: [ each prepareToQuit ] until: end ].
	(someClients copyWithoutAll: last) , last do: [ :each | self try: [ each close ] until: end ]
]

{ #category : 'class initialization' }
KafkaOpenClients class >> initialize [

	guard := Semaphore forMutualExclusion.
	clients := WeakSet new.
	SessionManager default registerUserClassNamed: self name
]

{ #category : 'adding' }
KafkaOpenClients class >> remove: aClient [

	guard critical: [ clients remove: aClient ifAbsent: [ ] ]
]

{ #category : 'system startup' }
KafkaOpenClients class >> shutDown: isQuitting [

	isQuitting ifTrue: [ self close: self clients within: self timeLimit ]
]

{ #category : 'system startup' }
KafkaOpenClients class >> startUp: isResuming [
	"True when the image comes from a file, and not when it was only saved."

	isResuming ifTrue: [ self clients do: [ :each | each abandon ] ]
]

{ #category : 'accessing' }
KafkaOpenClients class >> timeLimit [
	"How long all of them may take when Pharo quits."

	^ 10 seconds
]

{ #category : 'private' }
KafkaOpenClients class >> try: aBlock until: aTime [
	"One that fails or takes too long must not keep the others from closing, nor Pharo from quitting."

	[
		aBlock
			valueWithin: (aTime - Time millisecondClockValue max: 1) milliSeconds
			onTimeout: [ self traceCr: 'A Kafka client was not closed in time' ] ]
		on: Error
		do: [ :error | self traceCr: 'A Kafka client was not closed well: ' , error description ]
]
