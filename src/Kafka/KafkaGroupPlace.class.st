"
I say how far a KafkaGroup is in one partition.

```
(administration groupNamed: 'readers') places collect: [ :each | each partition -> each delay ]
```

- partition: an association from the name of the topic to the number;
- offset: that of the next record to read, as the group has committed it. nil when it has committed nothing;
- end: the offset that the next record of the partition gets;
- member: the KafkaGroupReader that has the partition now, or nil.
"
Class {
	#name : 'KafkaGroupPlace',
	#superclass : 'Object',
	#instVars : [
		'partition',
		'offset',
		'end',
		'member'
	],
	#category : 'Kafka-Administration',
	#package : 'Kafka',
	#tag : 'Administration'
}

{ #category : 'instance creation' }
KafkaGroupPlace class >> partition: anAssociation offset: anIntegerOrNil end: anInteger member: aKafkaGroupReaderOrNil [

	^ self new
		  setPartition: anAssociation
		  offset: anIntegerOrNil
		  end: anInteger
		  member: aKafkaGroupReaderOrNil;
		  yourself
]

{ #category : 'accessing' }
KafkaGroupPlace >> delay [
	"How many records are left to read. nil when the group has committed nothing here. The end is asked after the offset, so this is never negative, except when the topic was made again."

	^ offset ifNotNil: [ end - offset ]
]

{ #category : 'accessing' }
KafkaGroupPlace >> end [

	^ end
]

{ #category : 'accessing' }
KafkaGroupPlace >> member [

	^ member
]

{ #category : 'accessing' }
KafkaGroupPlace >> offset [

	^ offset
]

{ #category : 'accessing' }
KafkaGroupPlace >> partition [

	^ partition
]

{ #category : 'printing' }
KafkaGroupPlace >> printOn: aStream [

	aStream
		nextPutAll: partition key;
		nextPut: $-;
		print: partition value;
		nextPutAll: ' at ';
		print: offset;
		nextPutAll: ' of ';
		print: end
]

{ #category : 'initialization' }
KafkaGroupPlace >> setPartition: anAssociation offset: anIntegerOrNil end: anInteger member: aKafkaGroupReaderOrNil [

	partition := anAssociation.
	offset := anIntegerOrNil.
	end := anInteger.
	member := aKafkaGroupReaderOrNil
]
