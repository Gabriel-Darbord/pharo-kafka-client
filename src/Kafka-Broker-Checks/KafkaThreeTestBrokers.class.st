"
I am three brokers of Apache Kafka in one container, each in a process of its own, for the checks that kill one. The script checks/broker/three.sh starts them. I am removed after the tests that need me.
"
Class {
	#name : 'KafkaThreeTestBrokers',
	#superclass : 'KafkaTestBroker',
	#category : 'Kafka-Broker-Checks-Failures',
	#package : 'Kafka-Broker-Checks',
	#tag : 'Failures'
}

{ #category : 'testing' }
KafkaThreeTestBrokers class >> lastsWholeRun [

	^ false
]

{ #category : 'accessing' }
KafkaThreeTestBrokers >> address [

	^ ', ' join: (self listeners keys collect: [ :each | self addressOf: each ])
]

{ #category : 'operations' }
KafkaThreeTestBrokers >> addressOfBroker: anInteger [

	^ self addressOf: 'BROKER' , anInteger asString
]

{ #category : 'private' }
KafkaThreeTestBrokers >> brokers [

	^ 3
]

{ #category : 'accessing' }
KafkaThreeTestBrokers >> innerAddress [

	^ 'localhost:9092,localhost:9093,localhost:9094'
]

{ #category : 'operations' }
KafkaThreeTestBrokers >> isRunning: anInteger [

	^ (self run: ('kill -0 $(cat /tmp/broker-{1}.pid) 2> /dev/null && echo yes || echo no' format: { anInteger })) trimBoth = 'yes'
]

{ #category : 'operations' }
KafkaThreeTestBrokers >> kill: anInteger [
	"The number is that of the broker. It does not come back by itself."

	self run: ('kill -9 $(cat /tmp/broker-{1}.pid)' format: { anInteger })
]

{ #category : 'accessing' }
KafkaThreeTestBrokers >> listeners [

	^ {
		  ('BROKER1' -> 19092).
		  ('BROKER2' -> 19093).
		  ('BROKER3' -> 19094) } asOrderedDictionary
]

{ #category : 'operations' }
KafkaThreeTestBrokers >> pause: anInteger [
	"It hears and says nothing until #resume:, and then it does not know what happened meanwhile."

	self run: ('kill -STOP $(cat /tmp/broker-{1}.pid)' format: { anInteger })
]

{ #category : 'operations' }
KafkaThreeTestBrokers >> resume: anInteger [

	self run: ('kill -CONT $(cat /tmp/broker-{1}.pid)' format: { anInteger })
]

{ #category : 'accessing' }
KafkaThreeTestBrokers >> script [

	^ 'three.sh'
]

{ #category : 'operations' }
KafkaThreeTestBrokers >> start: anInteger [
	"One that was killed, with the records that it had. Answer when it is there."

	| starts |
	starts := self startsIn: self container.
	self run: '/tmp/start-broker.sh ' , anInteger asString.
	self waitUntil: [ (self startsIn: self container) > starts ]
]

{ #category : 'operations' }
KafkaThreeTestBrokers >> startAll [
	"Those that were killed."

	1 to: self brokers do: [ :each | (self isRunning: each) ifFalse: [ self start: each ] ]
]
