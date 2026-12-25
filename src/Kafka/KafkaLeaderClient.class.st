"
I work with the leaders of many partitions at once, in a process of my own. My subclasses say what the work is.

I never wait for one broker while another one could work. Connections are opened, and metadata is asked, in other processes, which wake me up when they are done.

A subclass has to answer:
- #work: does what can be done now, and answers after how many milliseconds I have to look again, or nil when only an event can change something;
- #role: the role of my connections, see KafkaCluster;
- #partitionStates: a KafkaPartitionState for each partition that I work with;
- #noteError:for:: a broker could not be reached, and this partition waits for it.

My slots:
- guard: protects my state. No promise is kept, and nothing is sent, while it is taken;
- wakeup: signaled when I should look again;
- connections: from a broker to the promise of the connection to it;
- isRefreshing, nextRefreshTime, refreshes: whether metadata is asked now, when it may be asked again, and how often that failed;
- failure: why I have stopped, nil while I work.
"
Class {
	#name : 'KafkaLeaderClient',
	#superclass : 'Object',
	#instVars : [
		'cluster',
		'guard',
		'wakeup',
		'process',
		'connections',
		'isRefreshing',
		'nextRefreshTime',
		'refreshes',
		'failure'
	],
	#category : 'Kafka-Connections',
	#package : 'Kafka',
	#tag : 'Connections'
}

{ #category : 'private' }
KafkaLeaderClient >> askMetadata [

	[
		cluster refreshMetadata.
		refreshes := 0 ]
		on: KafkaError
		do: [ :error | error isRetriable ifFalse: [ self stopBecause: error ] ]
]

{ #category : 'connections' }
KafkaLeaderClient >> connectionFor: aKafkaPartitionState [
	"To the leader of the partition, or nil when it is not there yet. Then I am woken up when it is."

	^ (self leaderFor: aKafkaPartitionState) ifNotNil: [ :leader |
			  | promise |
			  promise := connections at: leader ifAbsentPut: [
					             (cluster promiseOfConnectionTo: leader role: self role)
						             whenDone: [ wakeup signal ];
						             yourself ].
			  (promise isDone and: [ promise isFailed not ]) ifTrue: [ promise value ] ]
]

{ #category : 'accessing' }
KafkaLeaderClient >> failure [

	^ failure
]

{ #category : 'initialization' }
KafkaLeaderClient >> initialize [

	super initialize.
	guard := Semaphore forMutualExclusion.
	wakeup := Semaphore new.
	connections := Dictionary new.
	isRefreshing := false.
	nextRefreshTime := 0.
	refreshes := 0
]

{ #category : 'metadata' }
KafkaLeaderClient >> leaderFor: aKafkaPartitionState [
	"nil when it is not known now. Then metadata is asked in another process."

	| metadata leader |
	metadata := cluster knownMetadata.
	cluster isMetadataStale ifTrue: [ self refreshMetadata ].
	metadata == aKafkaPartitionState refusedMetadata ifFalse: [
		leader := metadata leaderOf: aKafkaPartitionState partition in: aKafkaPartitionState topic ].
	leader ifNil: [ self refreshMetadata ].
	^ leader
]

{ #category : 'connections' }
KafkaLeaderClient >> lookAtConnections [
	"I forget those that are of no more use. When one could not be opened, the partitions of that broker wait a little."

	connections copy keysAndValuesDo: [ :leader :promise |
			promise isDone ifTrue: [
					(promise isFailed or: [ promise value isUsable not ]) ifTrue: [
							connections removeKey: leader.
							promise isFailed ifTrue: [ guard critical: [ self postponePartitionsOf: leader because: promise error ] ] ] ] ]
]

{ #category : 'private' }
KafkaLeaderClient >> millisecondsUntil: times from: now [
	"Until the first of these times. A partition that could work now, and did not, waits for a connection or for metadata. I am woken up then. At most a second."

	| next |
	next := nextRefreshTime > now
		        ifTrue: [ nextRefreshTime min: now + 1000 ]
		        ifFalse: [ now + 1000 ].
	times do: [ :each | (each isNotNil and: [ each > now ]) ifTrue: [ next := next min: each ] ].
	^ next - Time millisecondClockValue max: 1
]

{ #category : 'private' }
KafkaLeaderClient >> noteError: aKafkaError for: aKafkaPartitionState [

	self subclassResponsibility
]

{ #category : 'accessing' }
KafkaLeaderClient >> partitionStates [

	self subclassResponsibility
]

{ #category : 'private' }
KafkaLeaderClient >> postpone: aKafkaPartitionState after: aKafkaError attempts: count [

	aKafkaPartitionState retryAt: Time millisecondClockValue + (cluster settings retryDelayAfter: count).
	aKafkaError isMetadataStale ifTrue: [ aKafkaPartitionState refusedMetadata: cluster knownMetadata ]
]

{ #category : 'connections' }
KafkaLeaderClient >> postponePartitionsOf: aKafkaBroker because: aKafkaError [

	aKafkaError isRetriable ifFalse: [ aKafkaError copy signal ].
	self partitionStates do: [ :each |
			(self leaderFor: each) = aKafkaBroker ifTrue: [
					self noteError: aKafkaError for: each.
					self postpone: each after: aKafkaError attempts: 1 ] ]
]

{ #category : 'metadata' }
KafkaLeaderClient >> refreshMetadata [
	"In another process. I wait a little before the next time, longer after each failure."

	(isRefreshing or: [ Time millisecondClockValue < nextRefreshTime ]) ifTrue: [ ^ self ].
	isRefreshing := true.
	[
		[ self askMetadata ] ensure: [
				refreshes := refreshes + 1.
				nextRefreshTime := Time millisecondClockValue + (cluster settings retryDelayAfter: refreshes).
				isRefreshing := false.
				wakeup signal ] ] forkAt: KafkaConnection priority named: 'Kafka asks for metadata'
]

{ #category : 'accessing' }
KafkaLeaderClient >> role [

	self subclassResponsibility
]

{ #category : 'running' }
KafkaLeaderClient >> run [
	"A failure of this method would leave all the others waiting, so it is told to them."

	[
		[ [ failure isNil ] whileTrue: [ self sleepFor: self work ] ]
			on: KafkaError
			do: [ :error | self stopBecause: error ] ]
		on: Error
		do: [ :error | self stopBecause: (KafkaError new messageText: 'The client has failed: ' , error description) ]
]

{ #category : 'running' }
KafkaLeaderClient >> sleepFor: millisecondsOrNil [
	"Several events are one reason to look again."

	millisecondsOrNil ifNil: [ wakeup wait ] ifNotNil: [ wakeup waitTimeoutMilliseconds: millisecondsOrNil ].
	wakeup consumeAllSignals
]

{ #category : 'running' }
KafkaLeaderClient >> start [

	process := [ self run ] forkAt: KafkaConnection priority named: self class name , ' of ' , cluster settings clientId
]

{ #category : 'running' }
KafkaLeaderClient >> stopBecause: aKafkaError [
	"The first reason counts."

	failure ifNil: [ failure := aKafkaError ].
	wakeup signal
]

{ #category : 'running' }
KafkaLeaderClient >> work [

	self subclassResponsibility
]
