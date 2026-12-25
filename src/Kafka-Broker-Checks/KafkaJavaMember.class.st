"
I am one member of a group for KafkaMixedGroupTest: a console consumer of Java that runs in the container of the broker, and writes what it reads to a file there.
"
Class {
	#name : 'KafkaJavaMember',
	#superclass : 'Object',
	#instVars : [
		'broker',
		'process',
		'file',
		'isDead'
	],
	#category : 'Kafka-Broker-Checks-Failures',
	#package : 'Kafka-Broker-Checks',
	#tag : 'Failures'
}

{ #category : 'operations' }
KafkaJavaMember >> die [

	isDead := true.
	broker run: 'kill -KILL ' , process
]

{ #category : 'initialization' }
KafkaJavaMember >> initialize [

	super initialize.
	isDead := false
]

{ #category : 'testing' }
KafkaJavaMember >> isDead [

	^ isDead
]

{ #category : 'operations' }
KafkaJavaMember >> leave [
	"It commits, leaves the group and ends."

	broker run: ('kill -TERM {1}; while kill -0 {1} 2> /dev/null; do sleep 0.1; done' format: { process })
]

{ #category : 'accessing' }
KafkaJavaMember >> readings [
	"From the partition to the number in the record. The last line of one that was killed may be cut short."

	| text |
	text := broker run: 'cat ' , file.
	^ (text copyUpToLast: Character lf) lines collect: [ :each |
			  | columns |
			  columns := each splitOn: Character tab.
			  (columns first withoutPrefix: 'Partition:') asInteger -> columns second asInteger ]
]

{ #category : 'operations' }
KafkaJavaMember >> startIn: aKafkaTestBroker group: aGroup topic: aTopic protocol: aString [
	"The protocol is consumer, the new one, or classic. The broker tells the new members how soon they are gone when they are silent. A classic one says it to the broker."

	| settings |
	broker := aKafkaTestBroker.
	file := '/tmp/' , UUID new asString36.
	settings := aString = 'classic'
		            ifTrue: [ ' --command-property session.timeout.ms=10000 --command-property heartbeat.interval.ms=1000' ]
		            ifFalse: [ '' ].
	process := (broker run:
		            ('kafka-console-consumer.sh --bootstrap-server localhost:9092 --group {1} --topic {2} --from-beginning --command-property group.protocol={3}{4} --formatter-property print.partition=true > {5} 2> {5}.errors & echo $!'
			             format: {
					             aGroup.
					             aTopic.
					             aString.
					             settings.
					             file })) trimBoth
]
