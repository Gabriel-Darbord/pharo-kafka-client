"
I am one member of a group for KafkaMixedGroupTest, and I remember what I read.

- readings: from the partition to the number in the record, in the order in which I read them;
- isDead: whether I was killed, and could not commit what I had read.
"
Class {
	#name : 'KafkaPharoMember',
	#superclass : 'Object',
	#instVars : [
		'consumer',
		'isDead',
		'readings'
	],
	#category : 'Kafka-Broker-Checks-Failures',
	#package : 'Kafka-Broker-Checks',
	#tag : 'Failures'
}

{ #category : 'operations' }
KafkaPharoMember >> die [
	"Nothing is sent, as when the virtual machine is killed."

	isDead := true.
	consumer abandon
]

{ #category : 'initialization' }
KafkaPharoMember >> initialize [

	super initialize.
	readings := OrderedCollection new.
	isDead := false
]

{ #category : 'testing' }
KafkaPharoMember >> isDead [

	^ isDead
]

{ #category : 'operations' }
KafkaPharoMember >> leave [

	consumer close
]

{ #category : 'accessing' }
KafkaPharoMember >> readings [

	^ readings
]

{ #category : 'operations' }
KafkaPharoMember >> start: aConsumer [

	consumer := aConsumer.
	[ consumer do: [ :record | readings add: record partition -> record valueString asInteger ] ] forkNamed: 'A member of a group'
]
