"
I am the message ConsumerProtocolAssignment of Apache Kafka, in the versions 0-3.

```
bytes := KafkaConsumerProtocolAssignment new bytesInVersion: 3.
KafkaConsumerProtocolAssignment fromBytes: bytes version: 3
```

KafkaCodeGenerator wrote me from protocol/messages/ConsumerProtocolAssignment.json. Do not change me by hand.
"
Class {
	#name : 'KafkaConsumerProtocolAssignment',
	#superclass : 'KafkaMessage',
	#instVars : [
		'assignedPartitions',
		'userData'
	],
	#category : 'Kafka-Messages-Shared',
	#package : 'Kafka-Messages',
	#tag : 'Shared'
}

{ #category : 'versions' }
KafkaConsumerProtocolAssignment class >> newestVersion [

	^ 3
]

{ #category : 'versions' }
KafkaConsumerProtocolAssignment class >> oldestFlexibleVersion [

	^ nil
]

{ #category : 'versions' }
KafkaConsumerProtocolAssignment class >> oldestVersion [

	^ 0
]

{ #category : 'accessing' }
KafkaConsumerProtocolAssignment >> assignedPartitions [
	"The list of topics and partitions assigned to this consumer."

	^ assignedPartitions
]

{ #category : 'accessing' }
KafkaConsumerProtocolAssignment >> assignedPartitions: anObject [

	assignedPartitions := anObject
]

{ #category : 'initialization' }
KafkaConsumerProtocolAssignment >> initialize [

	super initialize.
	assignedPartitions := #(  )
]

{ #category : 'reading' }
KafkaConsumerProtocolAssignment >> readFrom: aReader version: version [

	assignedPartitions := aReader arrayOf: [ KafkaConsumerProtocolAssignmentTopicPartition readFrom: aReader version: version ].
	userData := aReader nullableBytesValue.
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaConsumerProtocolAssignment >> userData [
	"User data."

	^ userData
]

{ #category : 'accessing' }
KafkaConsumerProtocolAssignment >> userData: anObject [

	userData := anObject
]

{ #category : 'writing' }
KafkaConsumerProtocolAssignment >> writeOn: aWriter version: version [

	aWriter array: assignedPartitions do: [ :each | each writeOn: aWriter version: version ].
	aWriter nullableBytesValue: userData.
	self writeTagsOn: aWriter version: version
]
