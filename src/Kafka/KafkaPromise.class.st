"
I am a value that comes later, or an error in its place. One process gives it to me, once. Any number of processes can wait for it.

```
promise := KafkaPromise new.
[ promise value: 42 ] fork.
promise wait ""=> 42""
```

- followers: the blocks to run when I am done.
"
Class {
	#name : 'KafkaPromise',
	#superclass : 'Object',
	#instVars : [
		'lock',
		'done',
		'isDone',
		'value',
		'error',
		'followers'
	],
	#category : 'Kafka-Connections',
	#package : 'Kafka',
	#tag : 'Connections'
}

{ #category : 'instance creation' }
KafkaPromise class >> failed: aKafkaError [

	^ self new
		  fail: aKafkaError;
		  yourself
]

{ #category : 'instance creation' }
KafkaPromise class >> value: anObject [

	^ self new
		  value: anObject;
		  yourself
]

{ #category : 'accessing' }
KafkaPromise >> error [
	"nil when there is none."

	^ error
]

{ #category : 'finishing' }
KafkaPromise >> fail: aKafkaError [

	self finish: [ error := aKafkaError ]
]

{ #category : 'private' }
KafkaPromise >> finish: aBlock [
	"Only the first time counts."

	| blocks |
	lock critical: [
			isDone ifTrue: [ ^ self ].
			aBlock value.
			isDone := true.
			blocks := followers.
			followers := #(  ) ].
	done signal.
	blocks do: [ :each | each cull: self ]
]

{ #category : 'initialization' }
KafkaPromise >> initialize [

	super initialize.
	lock := Semaphore forMutualExclusion.
	done := Semaphore new.
	isDone := false.
	followers := #(  )
]

{ #category : 'testing' }
KafkaPromise >> isDone [

	^ isDone
]

{ #category : 'waiting' }
KafkaPromise >> isDoneWithin: aDuration [
	"Waits, and answers whether I am done."

	isDone ifTrue: [ ^ true ].
	done waitTimeoutMilliseconds: aDuration asMilliSeconds.
	isDone ifTrue: [ done signal "for the next one that waits" ].
	^ isDone
]

{ #category : 'testing' }
KafkaPromise >> isFailed [

	^ error isNotNil
]

{ #category : 'printing' }
KafkaPromise >> printOn: aStream [

	super printOn: aStream.
	aStream nextPut: $(.
	isDone
		ifFalse: [ aStream nextPutAll: 'not done' ]
		ifTrue: [ aStream print: (error ifNil: [ value ]) ].
	aStream nextPut: $)
]

{ #category : 'accessing' }
KafkaPromise >> value [
	"nil as long as I am not done."

	^ value
]

{ #category : 'finishing' }
KafkaPromise >> value: anObject [

	self finish: [ value := anObject ]
]

{ #category : 'private' }
KafkaPromise >> valueOrSignal [

	error ifNotNil: [ error copy signal ].
	^ value
]

{ #category : 'waiting' }
KafkaPromise >> wait [
	"Answers the value, or signals the error."

	self waitUntilDone.
	^ self valueOrSignal
]

{ #category : 'waiting' }
KafkaPromise >> wait: aDuration [
	"The same, and signals KafkaTimeout when I am not done after this time. I can still be done later."

	(self isDoneWithin: aDuration) ifFalse: [ KafkaTimeout signal: 'There is no result after ' , aDuration humanReadablePrintString ].
	^ self valueOrSignal
]

{ #category : 'waiting' }
KafkaPromise >> waitUntilDone [
	"Signals nothing."

	[ isDone ] whileFalse: [
			done wait.
			done signal "for the next one that waits" ]
]

{ #category : 'finishing' }
KafkaPromise >> whenDone: aBlock [
	"Runs the block with me, at once when I am done already. Else the process that finishes me runs it, so it must be short."

	| isLate |
	lock critical: [
			isLate := isDone.
			isLate ifFalse: [ followers := followers copyWith: aBlock ] ].
	isLate ifTrue: [ aBlock cull: self ]
]
