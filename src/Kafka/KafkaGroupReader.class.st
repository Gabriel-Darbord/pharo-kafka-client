"
I am one consumer of a KafkaGroup, as the cluster described it.

```
(administration groupNamed: 'readers') members first partitions
```

- id: what the group calls me;
- instanceId: the name of a lasting member, or nil;
- clientId: the name that the client gives itself in its settings;
- host: where it connects from;
- partitions: those that I have to read. Each one is an association from the name of the topic to the number.
"
Class {
	#name : 'KafkaGroupReader',
	#superclass : 'Object',
	#instVars : [
		'id',
		'clientId',
		'host',
		'partitions',
		'instanceId'
	],
	#category : 'Kafka-Administration',
	#package : 'Kafka',
	#tag : 'Administration'
}

{ #category : 'accessing' }
KafkaGroupReader >> clientId [

	^ clientId
]

{ #category : 'accessing' }
KafkaGroupReader >> host [

	^ host
]

{ #category : 'accessing' }
KafkaGroupReader >> id [

	^ id
]

{ #category : 'accessing' }
KafkaGroupReader >> instanceId [
	"nil when the member did not say one."

	^ instanceId
]

{ #category : 'accessing' }
KafkaGroupReader >> partitions [
	"Associations from the name of the topic to the number."

	^ partitions
]

{ #category : 'private' }
KafkaGroupReader >> partitionsIn: bytes [
	"The version comes first. A newer one only adds something at the end."

	| reader version assignment |
	reader := KafkaReader on: bytes.
	version := reader int16 min: KafkaConsumerProtocolAssignment newestVersion.
	assignment := KafkaConsumerProtocolAssignment readFrom: reader version: version.
	^ assignment assignedPartitions flatCollect: [ :topic | topic partitions collect: [ :each | topic topic -> each ] ]
]

{ #category : 'printing' }
KafkaGroupReader >> printOn: aStream [

	aStream
		nextPutAll: 'reader ';
		nextPutAll: clientId;
		nextPutAll: ' at ';
		nextPutAll: host;
		nextPutAll: ' with ';
		print: partitions size;
		nextPutAll: ' partitions'
]

{ #category : 'initialization' }
KafkaGroupReader >> readFrom: aMember [

	self readNamesFrom: aMember.
	instanceId := aMember instanceId.
	partitions := aMember assignment topicPartitions flatCollect: [ :topic |
		              topic partitions collect: [ :each | topic topicName -> each ] ]
]

{ #category : 'initialization' }
KafkaGroupReader >> readFromClassic: aMember [
	"The members of a classic group share out the partitions themselves. The broker keeps the bytes in which they say it."

	self readNamesFrom: aMember.
	instanceId := aMember groupInstanceId.
	partitions := aMember memberAssignment ifEmpty: [ #(  ) ] ifNotEmpty: [ :bytes | self partitionsIn: bytes ]
]

{ #category : 'initialization' }
KafkaGroupReader >> readNamesFrom: aMember [

	id := aMember memberId.
	clientId := aMember clientId.
	host := aMember clientHost trimLeft: [ :each | each = $/ ]
]
