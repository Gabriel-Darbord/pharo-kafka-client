"
I read the records of topics.

```
consumer := KafkaConsumer on: 'localhost:9092' group: 'readers' topics: #( 'greetings' ).
consumer do: [ :record | Transcript crShow: record valueString ].
```

The consumers of one group share the partitions, and the broker keeps their place. Without a group I read all the partitions, from their beginning, and nobody keeps my place:

```
consumer := KafkaConsumer on: 'localhost:9092' topics: #( 'greetings' ).
[ consumer upToEnd ] ensure: [ consumer close ]
```

A record counts as read when the block of #do: has ended with it, or when #next or #poll: has answered it. An error in the block leaves #do:, and the record comes again the next time. What counts as read is committed from time to time, before another member gets a partition, and by #close. So each record is read at least once. After a crash, or when a member is put out of the group, those that were read since the last commit are read again.

I am for one process at a time. #stop and #close may come from another one.

Change these before the first record is read:

- startsAt: where a partition begins without a place: #earliest, #latest, or #error to signal an error. With #error I also signal a KafkaTruncatedLog when a log has lost records that I have read;
- readsCommitted: whether the records of transactions that are open or were given up are left out;
- commitsAlone: false when only #commit commits;
- commitInterval: how often I commit alone;
- maximumWait: how long a broker waits when it has nothing new;
- minimumBytes, maximumBytes, maximumPartitionBytes: how much a broker sends at once, at least, at most, and at most for one partition;
- maximumUnpackedSize: a batch that is larger when it is unpacked is refused;
- keyDecoder, valueDecoder: blocks that make an object of the bytes.

My own state:

- isCollecting: records are gathered that the user does not have yet, so nothing is committed;
- news: signaled when something has happened that I should look at;
- using: taken by the process that reads;
- incarnation, taken: of the assignment, when I looked at it the last time;
- record: the one that the block of #do: has now;
- comparisons: how often I have compared my places with the log of new leaders;
- resolveTime: when I may look for the places of partitions again, or compare them with the log of a new leader.
"
Class {
	#name : 'KafkaConsumer',
	#superclass : 'Object',
	#instVars : [
		'cluster',
		'assignment',
		'fetcher',
		'news',
		'using',
		'incarnation',
		'taken',
		'record',
		'resolveTime',
		'failures',
		'commitTime',
		'isStarted',
		'isStopping',
		'isClosed',
		'startsAt',
		'readsCommitted',
		'commitsAlone',
		'commitInterval',
		'maximumWait',
		'minimumBytes',
		'maximumBytes',
		'maximumPartitionBytes',
		'maximumUnpackedSize',
		'keyDecoder',
		'valueDecoder',
		'assignedBlock',
		'revokedBlock',
		'isCollecting',
		'comparisons'
	],
	#category : 'Kafka-Consumer',
	#package : 'Kafka',
	#tag : 'Consumer'
}

{ #category : 'instance creation' }
KafkaConsumer class >> on: aString group: groupId topics: names [
	"The brokers are as in 'localhost:9092, localhost:9093'."

	^ self new
		  setCluster: (KafkaCluster on: aString) group: groupId topics: names;
		  yourself
]

{ #category : 'instance creation' }
KafkaConsumer class >> on: aString group: groupId topicsMatching: aPattern [
	"All topics whose whole name matches, also those that are created later. The broker compares them, so the pattern is a regular expression of RE2, as in 'news-.*'. The topics in which Apache Kafka keeps its own data are left out."

	^ self new
		  setCluster: (KafkaCluster on: aString) group: groupId topicsMatching: aPattern;
		  yourself
]

{ #category : 'instance creation' }
KafkaConsumer class >> on: aString topics: names [
	"Without a group. The brokers are as in 'localhost:9092, localhost:9093'."

	^ self new
		  setCluster: (KafkaCluster on: aString) topics: names;
		  yourself
]

{ #category : 'closing' }
KafkaConsumer >> abandon [
	"Closes me without a word to the brokers: the connections belong to a Pharo that has ended, and another member can have my partitions already. Does not wait for the process that reads."

	isClosed := true.
	KafkaOpenClients remove: self.
	assignment abandon.
	fetcher stopBecause: (KafkaClosed new messageText: 'The consumer was closed when the image was started again').
	cluster close.
	news signal
]

{ #category : 'private' }
KafkaConsumer >> assignedPartitions [
	"I may not know my places in them yet, and may not be able to find them."

	self waitUntil: [
			self lookAtPartitions.
			taken isNotEmpty ].
	^ self currentPartitions
]

{ #category : 'accessing' }
KafkaConsumer >> assignment [

	^ assignment
]

{ #category : 'private' }
KafkaConsumer >> checkPlaces [
	"A broker can become a leader without the last records. Then they are lost, and others get their offsets. So before I ask a new leader for records I compare its log with my place, as the Java client does.

The group can have read from a leader that my metadata do not have yet, because the broker that sent them is behind. Then no log was cut, and the leader that I know cannot compare my place. This is UNKNOWN_LEADER_EPOCH, as a broker would say it: I ask for newer metadata, and the partition waits for them.

While the block of #do: has a record, my place is not up to date. Then I wait."

	record ifNotNil: [ ^ self ].
	self tryNowOrLater: [
			| metadata waiting early |
			metadata := cluster knownMetadata.
			waiting := fetcher partitionsToCheckIn: metadata.
			early := waiting select: [ :each | each isNewerThan: metadata ].
			self checkPlacesOf: (waiting copyWithoutAll: early) in: metadata.
			early ifNotEmpty: [
					cluster forgetMetadata.
					KafkaServerError signalCode: 75 ] ]
]

{ #category : 'private' }
KafkaConsumer >> checkPlacesOf: somePartitions in: aKafkaMetadata [
	"Records that are here already are asked for again, because the new leader may not have them."

	somePartitions ifNotEmpty: [ comparisons := comparisons + 1 ].
	somePartitions do: [ :each | fetcher restart: each ].
	self comparePlacesOf: (somePartitions select: [ :each | each knowsLeaderEpoch ]) in: aKafkaMetadata.
	fetcher noteChecked: somePartitions in: aKafkaMetadata
]

{ #category : 'closing' }
KafkaConsumer >> close [
	"Commits, when I do that alone, and leaves the group. Waits for the block that has a record now. When that block closes me, its record comes again."

	self stop.
	using critical: [
			isClosed ifTrue: [ ^ self ].
			isClosed := true.
			KafkaOpenClients remove: self.
			isStarted ifTrue: [
					(commitsAlone and: [ assignment incarnation = incarnation ]) ifTrue: [ self commitIfPossible ].
					assignment stop.
					fetcher stopBecause: (KafkaClosed new messageText: 'The consumer was closed') ].
			cluster close ]
]

{ #category : 'closing' }
KafkaConsumer >> closeForGood [
	"As #close. A lasting member also gives up its partitions at once."

	assignment leavesForGood: true.
	self close
]

{ #category : 'closing' }
KafkaConsumer >> closesLast [
	"See KafkaOpenClients."

	^ false
]

{ #category : 'accessing' }
KafkaConsumer >> cluster [

	^ cluster
]

{ #category : 'committing' }
KafkaConsumer >> commit [
	"All that counts as read, and the record that the block of #do: has now. Waits for the confirmation."

	using critical: [
			self prepareCommit.
			self commitOffsets ]
]

{ #category : 'private' }
KafkaConsumer >> commitFromTimeToTime [

	| offsets |
	isCollecting ifTrue: [ ^ self ].
	commitTime := Time millisecondClockValue + commitInterval asMilliSeconds.
	(offsets := self offsetsToCommit) isEmpty ifFalse: [ assignment commitSoon: offsets ]
]

{ #category : 'private' }
KafkaConsumer >> commitIfPossible [
	"When it does not work, the records are read again by whoever gets the partition."

	| offsets |
	isCollecting ifTrue: [ ^ self ].
	offsets := self offsetsToCommit.
	offsets isEmpty ifTrue: [ ^ self ].
	[ assignment commitLast: offsets ]
		on: KafkaError
		do: [ :error | error return ]
]

{ #category : 'settings' }
KafkaConsumer >> commitInterval: aDuration [

	commitInterval := aDuration
]

{ #category : 'private' }
KafkaConsumer >> commitOffsets [

	| offsets |
	offsets := self offsetsToCommit.
	offsets isEmpty ifFalse: [ assignment commit: offsets ]
]

{ #category : 'private' }
KafkaConsumer >> commitThrough: aKafkaSender [
	"In the transaction of a producer."

	using critical: [
			| offsets |
			commitsAlone ifTrue: [ KafkaError signal: 'A consumer whose offsets are committed in a transaction needs #commitsAlone: false' ].
			self prepareCommit.
			offsets := self offsetsToCommit.
			offsets isEmpty ifFalse: [ assignment commit: offsets through: aKafkaSender ] ]
]

{ #category : 'settings' }
KafkaConsumer >> commitsAlone [

	^ commitsAlone
]

{ #category : 'settings' }
KafkaConsumer >> commitsAlone: aBoolean [

	commitsAlone := aBoolean
]

{ #category : 'private' }
KafkaConsumer >> comparePlacesOf: somePartitions in: aKafkaMetadata [
	"The leader says where the records end that the leader of before wrote. The log was cut when that is before my place, or when it does not know."

	| ends cut |
	somePartitions ifEmpty: [ ^ self ].
	ends := self offsetFinder endsOf: (somePartitions
			         collect: [ :each | each key -> ((aKafkaMetadata leaderEpochOf: each partition in: each topic) -> each leaderEpoch) ]
			         as: Dictionary).
	cut := OrderedDictionary new.
	somePartitions do: [ :each |
			| end |
			end := ends at: each key.
			(end endOffset < 0 or: [ end leaderEpoch < 0 ])
				ifTrue: [ cut at: each put: nil ]
				ifFalse: [ end endOffset < each position ifTrue: [ cut at: each put: end ] ] ].
	cut ifNotEmpty: [ self goBackBefore: cut ]
]

{ #category : 'private' }
KafkaConsumer >> countAsRead [

	record ifNil: [ ^ self ].
	fetcher advancePast: record.
	record := nil
]

{ #category : 'private' }
KafkaConsumer >> currentPartitions [

	^ fetcher partitions
]

{ #category : 'private' }
KafkaConsumer >> decode: aKafkaRecord [

	keyDecoder ifNotNil: [ aKafkaRecord key: (keyDecoder value: aKafkaRecord key) ].
	valueDecoder ifNotNil: [ aKafkaRecord value: (valueDecoder value: aKafkaRecord value) ]
]

{ #category : 'reading' }
KafkaConsumer >> do: aBlock [
	"Gives each record to the block, and waits for more, until #stop or #close."

	isStopping := false.
	[ isStopping or: [ isClosed ] ] whileFalse: [
		using critical: [ isClosed ifFalse: [ self recordUnlessClosed ifNotNil: [ :each | self give: each to: aBlock ] ] ] ]
]

{ #category : 'private' }
KafkaConsumer >> drop: somePartitions [

	somePartitions ifEmpty: [ ^ self ].
	fetcher partitions: (self currentPartitions copyWithoutAll: somePartitions).
	somePartitions do: [ :each | fetcher move: each to: nil ]
]

{ #category : 'private' }
KafkaConsumer >> dropAll [
	"The coordinator has put me out of the group. Another member may read my partitions already, so there is nothing to commit."

	incarnation := assignment incarnation.
	self drop: self currentPartitions.
	taken := #(  )
]

{ #category : 'private' }
KafkaConsumer >> endOfPartitions [

	^ cluster retry: [ self offsetFinder endOf: taken ]
]

{ #category : 'private' }
KafkaConsumer >> findPlaces [

	self tryNowOrLater: [ self findPlacesOf: (self currentPartitions reject: [ :each | each hasPosition ]) ]
]

{ #category : 'private' }
KafkaConsumer >> findPlacesOf: somePartitions [
	"The committed place, when there is one and the broker still has a record there."

	| committed others |
	others := somePartitions.
	(somePartitions anySatisfy: [ :each | each isOutOfRange not ]) ifTrue: [
			committed := assignment committedOffsetsOf: (somePartitions collect: [ :each | each key ]).
			others := somePartitions select: [ :each | each isOutOfRange or: [ (committed offsetAt: each key) isNil ] ].
			(somePartitions copyWithoutAll: others) do: [ :each |
				fetcher move: each to: (committed offsetAt: each key) leaderEpoch: (committed leaderEpochAt: each key) ] ].
	others ifNotEmpty: [ self startPartitions: others ]
]

{ #category : 'private' }
KafkaConsumer >> give: aKafkaRecord to: aBlock [
	"When something leaves the block before its end, the record comes again."

	| partition result |
	partition := fetcher currentPartition.
	record := aKafkaRecord.
	result := [
		          self decode: aKafkaRecord.
		          aBlock value: aKafkaRecord ] ifCurtailed: [
			          record := nil.
			          isClosed ifFalse: [ fetcher move: partition to: aKafkaRecord offset leaderEpoch: partition leaderEpoch ] ].
	self countAsRead.
	^ result
]

{ #category : 'private' }
KafkaConsumer >> goBackBefore: cut [
	"From a partition to where its log was cut, or to nil. As in the Java client, I go on there. Only when nobody knows it I begin where a partition begins without a place."

	startsAt = #error ifTrue: [
			KafkaTruncatedLog signalFor: (cut collect: [ :end | end ifNotNil: [ end endOffset ] ]).
			^ self ].
	cut keysAndValuesDo: [ :partition :end |
		end
			ifNil: [ fetcher leaveRange: partition ]
			ifNotNil: [ fetcher move: partition to: end endOffset leaderEpoch: end leaderEpoch ] ]
]

{ #category : 'private' }
KafkaConsumer >> goBackTo: places [
	"From a partition to its offset and the epoch of its leader."

	isClosed ifTrue: [ ^ self ].
	places do: [ :each |
			(self currentPartitions identityIncludes: each key) ifTrue: [
				fetcher move: each key to: each value key leaderEpoch: each value value ] ]
]

{ #category : 'settings' }
KafkaConsumer >> groupInstanceId: aString [
	"Makes me a lasting member of the group. The one with the same name that comes after me gets my partitions back, and the others keep theirs, when it comes before the session timeout of the group is over. Each consumer of the group needs a name of its own."

	assignment instanceId: aString
]

{ #category : 'initialization' }
KafkaConsumer >> initialize [

	super initialize.
	news := Semaphore new.
	using := Mutex new.
	incarnation := 0.
	taken := #(  ).
	resolveTime := 0.
	failures := 0.
	commitTime := 0.
	isStarted := false.
	isStopping := false.
	isClosed := false.
	isCollecting := false.
	comparisons := 0.
	startsAt := #earliest.
	readsCommitted := false.
	commitsAlone := true.
	commitInterval := 5 seconds.
	maximumWait := 500 milliSeconds.
	minimumBytes := 1.
	maximumBytes := 50 * 1024 * 1024.
	maximumPartitionBytes := 1024 * 1024.
	maximumUnpackedSize := KafkaRecordBatch defaultMaximumUnpackedSize.
	assignedBlock := revokedBlock := [ ]
]

{ #category : 'testing' }
KafkaConsumer >> isClosed [

	^ isClosed
]

{ #category : 'private' }
KafkaConsumer >> isPast: aDictionary [
	"A partition that belongs to another member now is not mine to read."

	^ self currentPartitions allSatisfy: [ :each |
		  each hasPosition and: [ (aDictionary at: each key ifAbsent: [ 0 ]) <= each position ] ]
]

{ #category : 'settings' }
KafkaConsumer >> isolationLevel [
	"As the protocol says it."

	^ readsCommitted
		  ifTrue: [ 1 ]
		  ifFalse: [ 0 ]
]

{ #category : 'settings' }
KafkaConsumer >> keyDecoder: aBlock [
	"It gets the bytes of each key, or nil. #key of the record then answers its value."

	keyDecoder := aBlock
]

{ #category : 'private' }
KafkaConsumer >> look [

	self lookAtPartitions.
	fetcher isMissingPlaces ifTrue: [ self findPlaces ].
	fetcher isMissingChecks ifTrue: [ self checkPlaces ].
	(commitsAlone and: [ Time millisecondClockValue >= commitTime ]) ifTrue: [ self commitFromTimeToTime ]
]

{ #category : 'private' }
KafkaConsumer >> lookAtPartitions [

	self start.
	assignment notePoll.
	fetcher failure ifNotNil: [ :failure | failure copy signal ].
	assignment incarnation = incarnation ifFalse: [ self dropAll ].
	assignment partitions == taken ifFalse: [ self takePartitions: assignment partitions ]
]

{ #category : 'settings' }
KafkaConsumer >> maximumBytes [

	^ maximumBytes
]

{ #category : 'settings' }
KafkaConsumer >> maximumBytes: anInteger [

	maximumBytes := anInteger
]

{ #category : 'settings' }
KafkaConsumer >> maximumPartitionBytes [

	^ maximumPartitionBytes
]

{ #category : 'settings' }
KafkaConsumer >> maximumPartitionBytes: anInteger [

	maximumPartitionBytes := anInteger
]

{ #category : 'settings' }
KafkaConsumer >> maximumUnpackedSize [

	^ maximumUnpackedSize
]

{ #category : 'settings' }
KafkaConsumer >> maximumUnpackedSize: anInteger [

	maximumUnpackedSize := anInteger
]

{ #category : 'settings' }
KafkaConsumer >> maximumWait [

	^ maximumWait
]

{ #category : 'settings' }
KafkaConsumer >> maximumWait: aDuration [

	maximumWait := aDuration
]

{ #category : 'settings' }
KafkaConsumer >> minimumBytes [

	^ minimumBytes
]

{ #category : 'settings' }
KafkaConsumer >> minimumBytes: anInteger [

	minimumBytes := anInteger
]

{ #category : 'private' }
KafkaConsumer >> move: somePartitions to: aDictionary foundBy: aKafkaOffsetFinder [

	somePartitions do: [ :each |
		fetcher move: each to: (aDictionary at: each key) leaderEpoch: (aKafkaOffsetFinder leaderEpochOf: each key) ]
]

{ #category : 'reading' }
KafkaConsumer >> next [
	"Waits for the next record."

	[ (self nextWithin: 1 minute) ifNotNil: [ :each | ^ each ] ] repeat
]

{ #category : 'reading' }
KafkaConsumer >> nextWithin: aDuration [
	"Answers nil when there is none after this time. Another process can close me while I wait."

	| end left |
	end := Time millisecondClockValue + aDuration asMilliSeconds.
	[
		left := end - Time millisecondClockValue.
		using critical: [
			(self recordWithin: ((left min: 100) max: 0) milliSeconds) ifNotNil: [ :found | ^ self give: found to: #yourself ] ].
		left > 0 ] whileTrue.
	^ nil
]

{ #category : 'private' }
KafkaConsumer >> offsetFinder [

	^ (KafkaOffsetFinder in: cluster)
		  isolationLevel: self isolationLevel;
		  yourself
]

{ #category : 'committing' }
KafkaConsumer >> offsetsToCommit [
	"What I have read and the group does not know yet."

	| offsets |
	offsets := KafkaConsumedOffsets new.
	self currentPartitions do: [ :each |
			(each hasPosition and: [ (assignment hasCommitted: each position at: each key) not ]) ifTrue: [
				offsets at: each key put: each position leaderEpoch: each leaderEpoch ] ].
	^ offsets
]

{ #category : 'settings' }
KafkaConsumer >> onlyPartitions: indexes [
	"Without a group. The numbers of the partitions to read."

	assignment chosen: indexes
]

{ #category : 'partitions' }
KafkaConsumer >> partitions [
	"The KafkaConsumerPartition objects that I read now."

	^ using critical: [
			  self waitForPartitions.
			  self currentPartitions ]
]

{ #category : 'reading' }
KafkaConsumer >> poll: aDuration [
	"Waits at most so long for a record, and answers it with those that are here already, at most 500."

	^ Array streamContents: [ :found |
			  (self nextWithin: aDuration) ifNotNil: [ :first |
					  found nextPut: first.
					  using critical: [ self takeWaitingOn: found ] ] ]
]

{ #category : 'settings' }
KafkaConsumer >> pollInterval: aDuration [
	"How long I may work on what I have read, without asking for more, before another member of the group gets my partitions."

	assignment pollInterval: aDuration
]

{ #category : 'private' }
KafkaConsumer >> prepareCommit [

	self start.
	assignment incarnation = incarnation ifFalse: [ KafkaServerError signalCode: 25 ].
	assignment keepsOffsets ifFalse: [ KafkaNotSupported signal: 'Only a consumer with a group can commit its offsets' ].
	self countAsRead
]

{ #category : 'closing' }
KafkaConsumer >> prepareToQuit [
	"See KafkaOpenClients. My #do: ends after the record that it has."

	self stop
]

{ #category : 'settings' }
KafkaConsumer >> readsCommitted [

	^ readsCommitted
]

{ #category : 'settings' }
KafkaConsumer >> readsCommitted: aBoolean [

	readsCommitted := aBoolean
]

{ #category : 'private' }
KafkaConsumer >> recordUnlessClosed [
	"#abandon does not wait for the process that reads. For #do: it is an end like any other."

	^ [ self recordWithin: 100 milliSeconds ]
		  on: KafkaClosed
		  do: [ :error |
				  isClosed ifFalse: [ error pass ].
				  nil ]
]

{ #category : 'private' }
KafkaConsumer >> recordWithin: aDuration [
	"The next record, not counted as read yet, or nil. All that has to be done from time to time is done here, in the process of the user."

	| end left |
	end := Time millisecondClockValue + aDuration asMilliSeconds.
	[
		self look.
		fetcher nextRecord ifNotNil: [ :found | ^ found ].
		left := end - Time millisecondClockValue.
		left > 0 ] whileTrue: [
			news waitTimeoutMilliseconds: left.
			news consumeAllSignals ].
	^ nil
]

{ #category : 'private' }
KafkaConsumer >> seek: aBlock [
	"The block gets a KafkaOffsetFinder and the partitions, and answers their offsets."

	using critical: [
			| partitions finder |
			partitions := self assignedPartitions.
			finder := self offsetFinder.
			self
				move: partitions
				to: (cluster retry: [ aBlock value: finder value: (partitions collect: [ :each | each key ]) ])
				foundBy: finder ]
]

{ #category : 'moving' }
KafkaConsumer >> seek: offset partition: index of: aTopicName [

	using critical: [
			| partition |
			partition := self assignedPartitions detect: [ :each | each partition = index and: [ each topic = aTopicName ] ] ifNone: [
					             KafkaNoPlace signal: ('The consumer does not read {1}-{2} now' format: {
								              aTopicName.
								              index }) ].
			fetcher move: partition to: offset ]
]

{ #category : 'moving' }
KafkaConsumer >> seekToBeginning [
	"In all the partitions that I have now."

	self seek: [ :finder :keys | finder beginningOf: keys ]
]

{ #category : 'moving' }
KafkaConsumer >> seekToCommitted [
	"Back to where the group is, as a new member would begin. For after a transaction that was given up."

	using critical: [ self assignedPartitions do: [ :each | fetcher move: each to: nil ] ]
]

{ #category : 'moving' }
KafkaConsumer >> seekToEnd [
	"In all the partitions that I have now."

	self seek: [ :finder :keys | finder endOf: keys ]
]

{ #category : 'moving' }
KafkaConsumer >> seekToLast: count [
	"So many offsets before the end of each partition that I have now, or to its beginning. There can be fewer records than offsets: a transaction uses some, and a compacted topic has holes."

	self seek: [ :finder :keys |
			| beginning |
			beginning := finder beginningOf: keys.
			(finder endOf: keys) associations
				collect: [ :each | each key -> (each value - count max: (beginning at: each key)) ]
				as: Dictionary ]
]

{ #category : 'moving' }
KafkaConsumer >> seekToTime: aDateAndTime [
	"To the first record of each partition that is not older, or to the end."

	self seek: [ :finder :keys | finder offsetsOf: keys since: aDateAndTime ]
]

{ #category : 'initialization' }
KafkaConsumer >> setCluster: aKafkaCluster group: groupId topics: names [

	cluster := aKafkaCluster.
	assignment := (KafkaGroupMember in: aKafkaCluster topics: names news: news)
		              groupId: groupId;
		              pollInterval: 5 minutes;
		              yourself.
	fetcher := KafkaFetcher for: self news: news
]

{ #category : 'initialization' }
KafkaConsumer >> setCluster: aKafkaCluster group: groupId topicsMatching: aString [

	self setCluster: aKafkaCluster group: groupId topics: #(  ).
	assignment pattern: aString
]

{ #category : 'initialization' }
KafkaConsumer >> setCluster: aKafkaCluster topics: names [

	cluster := aKafkaCluster.
	assignment := KafkaWholeTopics in: aKafkaCluster topics: names news: news.
	fetcher := KafkaFetcher for: self news: news
]

{ #category : 'accessing' }
KafkaConsumer >> settings [

	^ cluster settings
]

{ #category : 'private' }
KafkaConsumer >> start [

	isClosed ifTrue: [ KafkaClosed signal: 'The consumer was closed' ].
	isStarted ifTrue: [ ^ self ].
	KafkaOpenClients add: self.
	assignment start.
	fetcher start.
	isStarted := true
]

{ #category : 'private' }
KafkaConsumer >> startPartitions: somePartitions [

	| keys finder |
	keys := somePartitions collect: [ :each | each key ].
	startsAt = #error ifTrue: [
			KafkaNoPlace signal:
				('There is no place to start at for {1}' format: { (', ' join: (somePartitions collect: [ :each | each placeName ])) }) ].
	finder := self offsetFinder.
	self
		move: somePartitions
		to: (startsAt = #earliest
				 ifTrue: [ finder beginningOf: keys ]
				 ifFalse: [ finder endOf: keys ])
		foundBy: finder
]

{ #category : 'settings' }
KafkaConsumer >> startsAt: aSymbol [
	"#earliest, #latest or #error."

	(#( earliest latest error ) includes: aSymbol) ifFalse: [
		KafkaNotSupported signal: 'A partition can start at #earliest, #latest or #error, and not at ' , aSymbol printString ].
	startsAt := aSymbol
]

{ #category : 'closing' }
KafkaConsumer >> stop [
	"#do: ends after the record that it has now. I can be used again."

	isStopping := true.
	news signal
]

{ #category : 'private' }
KafkaConsumer >> takePartitions: keys [
	"Those that I give back are committed first. Then the coordinator may give them to another member."

	| revoked added |
	revoked := self currentPartitions reject: [ :each | keys includes: each key ].
	revoked ifNotEmpty: [
			revokedBlock cull: revoked.
			commitsAlone ifTrue: [ self commitIfPossible ].
			self drop: revoked ].
	added := keys
		         reject: [ :each | taken includes: each ]
		         thenCollect: [ :each | KafkaConsumerPartition topic: each key partition: each value ].
	fetcher partitions: self currentPartitions , added.
	taken := keys.
	resolveTime := 0.
	assignment owns: keys incarnation: incarnation.
	added ifNotEmpty: [ assignedBlock cull: added ]
]

{ #category : 'private' }
KafkaConsumer >> takeWaitingOn: aStream [
	"Nothing is committed here, because the user does not have these records yet. After an error the user gets what was found, and the error comes again the next time."

	[
		[ aStream position < 500 ] whileTrue: [
			fetcher nextRecord ifNil: [ ^ self ] ifNotNil: [ :each | aStream nextPut: (self give: each to: #yourself) ] ] ]
		on: Error
		do: [ :error | error return ]
]

{ #category : 'private' }
KafkaConsumer >> tryNowOrLater: aBlock [
	"When a broker does not answer, I try again a little later."

	| now |
	now := Time millisecondClockValue.
	now < resolveTime ifTrue: [ ^ self ].
	[
		aBlock value.
		failures := 0 ]
		on: KafkaError
		do: [ :error |
				(error isRetriable or: [ error isMemberLost ]) ifFalse: [ error pass ].
				error isMetadataStale ifTrue: [ cluster forgetMetadata ].
				failures := failures + 1.
				resolveTime := now + (cluster settings retryDelayAfter: failures) ]
]

{ #category : 'reading' }
KafkaConsumer >> upToEnd [
	"All the records until the end that the partitions have now. After an error none of them counts as read."

	^ using critical: [
			  | places |
			  places := self partitions collect: [ :each | each -> (each position -> each leaderEpoch) ].
			  isCollecting := true.
			  [
			  Array streamContents: [ :stream |
				  [ self upToEndDo: [ :each | stream nextPut: each ] ] ifCurtailed: [ self goBackTo: places ] ] ] ensure: [
				  isCollecting := false ] ]
]

{ #category : 'reading' }
KafkaConsumer >> upToEndDo: aBlock [
	"Gives each record to the block until the end that the partitions have now. Does not wait for more. A new leader may have less of a log than the one of before. Then the end comes earlier."

	using critical: [
			| end seen |
			self waitForPartitions.
			seen := comparisons.
			end := self endOfPartitions.
			[
				seen = comparisons ifFalse: [
						seen := comparisons.
						self endOfPartitions keysAndValuesDo: [ :key :offset |
							end at: key ifPresent: [ :before | end at: key put: (before min: offset) ] ] ].
				isClosed or: [ self isPast: end ] ] whileFalse: [
				(self recordWithin: 100 milliSeconds) ifNotNil: [ :each | self give: each to: aBlock ] ] ]
]

{ #category : 'settings' }
KafkaConsumer >> valueDecoder: aBlock [
	"It gets the bytes of each value, or nil. #value of the record then answers its value."

	valueDecoder := aBlock
]

{ #category : 'private' }
KafkaConsumer >> waitForPartitions [
	"Until I have some, and know my places in them."

	self waitUntil: [
			self look.
			taken isNotEmpty and: [ fetcher isMissingPlaces not and: [ record isNotNil or: [ fetcher isMissingChecks not ] ] ] ]
]

{ #category : 'private' }
KafkaConsumer >> waitUntil: aBlock [

	| end |
	end := Time millisecondClockValue + cluster settings retryTimeout asMilliSeconds.
	aBlock whileFalse: [
			Time millisecondClockValue > end ifTrue: [ KafkaTimeout signal: 'The consumer got no partition' ].
			news waitTimeoutMilliseconds: 100 ]
]

{ #category : 'settings' }
KafkaConsumer >> whenAssigned: aBlock [
	"It gets the KafkaConsumerPartition objects that I read from now on."

	assignedBlock := aBlock
]

{ #category : 'settings' }
KafkaConsumer >> whenRevoked: aBlock [
	"It gets the KafkaConsumerPartition objects that another member gets, before I commit them."

	revokedBlock := aBlock
]
