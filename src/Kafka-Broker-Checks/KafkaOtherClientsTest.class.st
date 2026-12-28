"
I compare what Pharo writes and reads with two clients that are not ours: the console tools of Java, and the Python package confluent-kafka, which is made on librdkafka. Each writes 100,000 random records, and the others read the same ones, with the same place, time, key, value and headers.

Each record becomes one line of text, in the form that the other client prints. The Python side is in checks/python.

- text: one long random string. The values are pieces of it.
"
Class {
	#name : 'KafkaOtherClientsTest',
	#superclass : 'KafkaBrokerTestCase',
	#instVars : [
		'values',
		'text'
	],
	#category : 'Kafka-Broker-Checks-Clients',
	#package : 'Kafka-Broker-Checks',
	#tag : 'Clients'
}

{ #category : 'private - lines' }
KafkaOtherClientsTest >> asBase64: anObject [

	^ anObject ifNil: [ '-' ] ifNotNil: [ '=' , (self asBytes: anObject) base64Encoded ]
]

{ #category : 'private - lines' }
KafkaOtherClientsTest >> asBytes: aStringOrBytes [

	^ aStringOrBytes isString
		  ifTrue: [ aStringOrBytes utf8Encoded ]
		  ifFalse: [ aStringOrBytes ]
]

{ #category : 'private - lines' }
KafkaOtherClientsTest >> asText: anObject [

	anObject ifNil: [ ^ 'null' ].
	^ anObject isString
		  ifTrue: [ anObject ]
		  ifFalse: [ anObject utf8Decoded ]
]

{ #category : 'private - lines' }
KafkaOtherClientsTest >> assert: lines equal: expected [
	"The lines of one partition come in the order of their offsets, and those of different partitions in any order."

	| actualOf expectedOf |
	self assert: lines size equals: self numberOfRecords.
	self assert: expected size equals: self numberOfRecords.
	actualOf := lines groupedBy: [ :line | self partitionOf: line ].
	expectedOf := expected groupedBy: [ :line | self partitionOf: line ].
	self assertCollection: actualOf keys hasSameElements: expectedOf keys.
	expectedOf keysAndValuesDo: [ :partition :all |
		all with: (actualOf at: partition) do: [ :one :other | one = other ifFalse: [ self assert: other equals: one ] ] ]
]

{ #category : 'private - records' }
KafkaOtherClientsTest >> assert: read is: sent [

	self assert: read size equals: sent size.
	read with: sent do: [ :one :other | self assert: (self contentOf: one) equals: (self contentOf: other) ]
]

{ #category : 'private - records' }
KafkaOtherClientsTest >> assertNoKeysOf: read areFrom: sent [
	"Java chooses the partitions of the records without a key, so only the order in each of them is known."

	| contents all |
	contents := sent select: [ :each | each key isNil ] thenCollect: [ :each | self contentOf: each ].
	all := read select: [ :each | each key isNil ].
	self assertCollection: (all collect: [ :each | self contentOf: each ] as: Bag) equals: contents asBag.
	(all groupedBy: [ :each | each partition ]) do: [ :records |
			| rest |
			rest := contents readStream.
			records do: [ :each |
					| content |
					content := self contentOf: each.
					[
						self deny: rest atEnd.
						rest next = content ] whileFalse ] ]
]

{ #category : 'private - containers' }
KafkaOtherClientsTest >> besideBroker: anImage [
	"A container that reaches the broker as localhost:9092, and waits for commands."

	^ (TCContainer image: anImage)
		  entrypoint: #( 'sleep' 'infinity' );
		  command: #(  );
		  customize: [ :request | (request at: 'HostConfig') at: 'NetworkMode' put: 'container:' , self broker container id ];
		  yourself
]

{ #category : 'accessing' }
KafkaOtherClientsTest >> codecNames [
	"Each has the same share of the records."

	^ #( 'none' 'gzip' 'zstd' 'lz4' 'snappy' )
]

{ #category : 'private - lines' }
KafkaOtherClientsTest >> consoleLineFor: aRecord [
	"In the form that the console producer reads."

	^ String tab join: {
			  (',' join:
				   (aRecord headers collect: [ :each | String streamContents: [ :stream | stream << each key << ':' << each value ] ])).
			  (self asText: aRecord key).
			  (self asText: aRecord value) }
]

{ #category : 'private - records' }
KafkaOtherClientsTest >> contentOf: aRecord [
	"What the user gave, without the place and the time."

	^ {
		  (self asBase64: aRecord key).
		  (self asBase64: aRecord value).
		  (aRecord headers collect: [ :each | each key -> (self asBase64: each value) ] as: Array) }
]

{ #category : 'accessing' }
KafkaOtherClientsTest >> defaultTimeLimit [

	^ 10 minutes
]

{ #category : 'private - lines' }
KafkaOtherClientsTest >> javaCommand [

	^ 'kafka-console-consumer.sh --bootstrap-server localhost:9092 --from-beginning --max-messages {1} --topic {2}{3}' format: {
			  self numberOfRecords.
			  topic.
			  ('' join: (#( 'timestamp' 'partition' 'offset' 'headers' 'key' 'value' ) collect: [ :each |
					    String streamContents: [ :stream | stream << ' --formatter-property print.' << each << '=true' ] ])) }
]

{ #category : 'private - lines' }
KafkaOtherClientsTest >> javaLineFor: aRecord [

	| headers |
	headers := aRecord headers ifEmpty: [ 'NO_HEADERS' ] ifNotEmpty: [ :all |
		           ',' join:
			           (all collect: [ :each | String streamContents: [ :stream | stream << each key << ':' << (self asText: each value) ] ]) ].
	^ String tab join: {
			  ('CreateTime:' , aRecord timestamp asString).
			  ('Partition:' , aRecord partition asString).
			  ('Offset:' , aRecord offset asString).
			  headers.
			  (self asText: aRecord key).
			  (self asText: aRecord value) }
]

{ #category : 'private - containers' }
KafkaOtherClientsTest >> linesOf: aCommand in: aContainer [

	| result |
	result := aContainer run: aCommand.
	result isSuccess ifFalse: [ self fail: result errorOutput ].
	^ (result output splitOn: Character lf) allButLast
]

{ #category : 'accessing' }
KafkaOtherClientsTest >> numberForEachCodec [

	^ self numberOfRecords // self codecNames size
]

{ #category : 'accessing' }
KafkaOtherClientsTest >> numberOfRecords [

	^ 100000
]

{ #category : 'private - lines' }
KafkaOtherClientsTest >> partitionOf: aLine [

	| columns |
	columns := aLine splitOn: Character tab.
	^ (columns first beginsWith: 'CreateTime')
		  ifTrue: [ (columns second withoutPrefix: 'Partition:') asInteger ]
		  ifFalse: [ columns first asInteger ]
]

{ #category : 'private - containers' }
KafkaOtherClientsTest >> python [

	| container result |
	container := self besideBroker:
		             'python:3.13.17-slim-trixie@sha256:d98cc29d3266e535dd9da1099688d9cb3ca4753813571e071763d17725460962'.
	#( 'records.py' 'requirements.txt' ) do: [ :each |
			container
				copyFile: (KafkaRepository fileAt: {
							 'checks'.
							 'python'.
							 each })
				to: '/checks/' , each ].
	container start.
	result := container run: 'pip install --require-hashes -r /checks/requirements.txt'.
	self assert: result exitCode equals: 0.
	^ container
]

{ #category : 'private - lines' }
KafkaOtherClientsTest >> pythonLineFor: aRecord [

	^ String tab join: {
			  aRecord partition asString.
			  aRecord offset asString.
			  aRecord timestamp asString.
			  (self asBase64: aRecord key).
			  (self asBase64: aRecord value).
			  (' ' join: (aRecord headers collect: [ :each |
					    String streamContents: [ :stream | stream << (self asBase64: each key) << ':' << (self asBase64: each value) ] ])) }
]

{ #category : 'private - records' }
KafkaOtherClientsTest >> randomRecord [
	"The console producer of Java wants at least one header, and cuts the headers at commas and colons, so there are none in them."

	| record |
	record := KafkaRecord to: topic value: self randomValue.
	record timestamp: DateAndTime now asUnixTime * 1000 + (values upTo: 1000).
	(values onceIn: 10) ifFalse: [ record key: (self textUpTo: 20) ].
	(values upTo: 3) timesRepeat: [
		record headerAt: ((self textUpTo: 10) copyWithoutAll: ',:') put: ((self textUpTo: 20) copyWithoutAll: ',:') ].
	^ record
]

{ #category : 'private - records' }
KafkaOtherClientsTest >> randomValue [

	(values onceIn: 50) ifTrue: [ ^ nil ].
	(values onceIn: 1000) ifTrue: [ ^ self textUpTo: 100000 ].
	(values onceIn: 20) ifTrue: [ ^ self textUpTo: 3000 ].
	^ self textUpTo: 200
]

{ #category : 'running' }
KafkaOtherClientsTest >> setUp [

	super setUp.
	values := KafkaRandomValues seed: 92.
	text := (1 to: 200000) collect: [ :each | values character ] as: String
]

{ #category : 'tests' }
KafkaOtherClientsTest >> testOthersReadWhatPharoWrites [
	"Pharo reads them too, in the same run."

	| records expected |
	records := self writeRecords.
	self assert: (self broker linesOf: self javaCommand) equal: (records collect: [ :each | self javaLineFor: each ]).
	expected := records collect: [ :each | self pythonLineFor: each ].
	self assert: (self linesOf: 'python /checks/records.py read localhost:9092 ' , topic in: self python) equal: expected.
	self assert: (self consumer upToEnd collect: [ :each | self pythonLineFor: each ]) equal: expected
]

{ #category : 'tests' }
KafkaOtherClientsTest >> testPharoReadsWhatJavaWrites [
	"The console producer reads one record on each line, and sends them in this order. It runs once for each codec. The partition of a key is the one that Pharo chooses."

	| sent container read partitioner |
	container := self besideBroker: self broker container image.
	sent := self codecNames flatCollect: [ :codec |
			        | records |
			        records := (1 to: self numberForEachCodec) collect: [ :each | self randomRecord ].
			        container
				        copy: (String streamContents: [ :stream |
							         records do: [ :each |
									         stream
										         nextPutAll: (self consoleLineFor: each);
										         lf ] ])
				        to: '/tmp/records-' , codec.
			        records ].
	container start.
	self codecNames do: [ :codec |
			self
				linesOf:
					('/opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic {1} --compression-codec {2} --reader-property parse.key=true --reader-property parse.headers=true --reader-property null.marker=null < /tmp/records-{2}'
						 format: {
								 topic.
								 codec })
				in: container ].
	read := self consumer upToEnd.
	self assert: read size equals: self numberOfRecords.
	partitioner := KafkaPartitioner new.
	0 to: 3 do: [ :partition |
			self
				assert: (read select: [ :each | each partition = partition and: [ each key isNotNil ] ])
				is:
				(sent select: [ :each | each key isNotNil and: [ (partitioner partitionForKey: each key utf8Encoded in: 4) = partition ] ]) ].
	self assertNoKeysOf: read areFrom: sent
]

{ #category : 'tests' }
KafkaOtherClientsTest >> testPharoReadsWhatPythonWrites [

	| command lines |
	command := 'python /checks/records.py write localhost:9092 {1} {2} 92 {3}' format: {
			           topic.
			           self numberForEachCodec.
			           (' ' join: self codecNames) }.
	lines := self linesOf: command in: self python.
	self assert: (self consumer upToEnd collect: [ :each | self pythonLineFor: each ]) equal: lines
]

{ #category : 'private - records' }
KafkaOtherClientsTest >> textUpTo: anInteger [
	"A string of random length, shorter than the number."

	| size start |
	size := (values upTo: anInteger) - 1.
	start := values upTo: text size - size.
	^ text copyFrom: start to: start + size - 1
]

{ #category : 'private - records' }
KafkaOtherClientsTest >> writeRecords [
	"The records with their place. Some have no headers."

	^ self codecNames flatCollect: [ :codec |
			  | producer deliveries |
			  producer := self producer.
			  producer compression: codec asSymbol.
			  deliveries := (1 to: self numberForEachCodec) collect: [ :each |
					                | record |
					                record := self randomRecord.
					                (values onceIn: 4) ifTrue: [ record headers: #(  ) ].
					                record -> (producer sendRecord: record) ].
			  producer flush.
			  deliveries collect: [ :each |
					  each key
						  partition: each value partition;
						  offset: each value offset;
						  yourself ] ]
]
