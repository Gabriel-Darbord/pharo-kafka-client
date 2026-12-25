"
I am three brokers of Apache Kafka in one container, each in a process of its own, for the check that kills one. The script checks/broker/three.sh starts them. I am removed after the tests that need me.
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

{ #category : 'private' }
KafkaThreeTestBrokers >> brokers [

	^ 3
]

{ #category : 'accessing' }
KafkaThreeTestBrokers >> innerAddress [

	^ 'localhost:9092,localhost:9093,localhost:9094'
]

{ #category : 'operations' }
KafkaThreeTestBrokers >> kill: anInteger [
	"The number is that of the broker. It does not come back."

	self run: ('kill -9 $(cat /tmp/broker-{1}.pid)' format: { anInteger })
]

{ #category : 'accessing' }
KafkaThreeTestBrokers >> listeners [

	^ {
		  ('BROKER1' -> 19092).
		  ('BROKER2' -> 19093).
		  ('BROKER3' -> 19094) } asOrderedDictionary
]

{ #category : 'accessing' }
KafkaThreeTestBrokers >> script [

	^ 'three.sh'
]
