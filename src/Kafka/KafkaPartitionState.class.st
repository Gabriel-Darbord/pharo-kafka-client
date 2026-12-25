"
I am what a KafkaLeaderClient knows about its work with one partition.

- partition: the number of the partition in the topic;
- retryTime: when I may ask again after a failure, in milliseconds;
- refusedMetadata: the metadata that named the wrong leader. I wait for other metadata.
"
Class {
	#name : 'KafkaPartitionState',
	#superclass : 'Object',
	#instVars : [
		'topic',
		'partition',
		'retryTime',
		'refusedMetadata'
	],
	#category : 'Kafka-Connections',
	#package : 'Kafka',
	#tag : 'Connections'
}

{ #category : 'instance creation' }
KafkaPartitionState class >> topic: aString partition: index [

	^ self new
		  setTopic: aString partition: index;
		  yourself
]

{ #category : 'initialization' }
KafkaPartitionState >> initialize [

	super initialize.
	retryTime := 0
]

{ #category : 'accessing' }
KafkaPartitionState >> partition [

	^ partition
]

{ #category : 'accessing' }
KafkaPartitionState >> placeName [
	"As 'greetings-0'."

	^ String streamContents: [ :stream | self printPlaceOn: stream ]
]

{ #category : 'printing' }
KafkaPartitionState >> printOn: aStream [

	super printOn: aStream.
	aStream nextPutAll: ' for '.
	self printPlaceOn: aStream
]

{ #category : 'printing' }
KafkaPartitionState >> printPlaceOn: aStream [

	aStream
		nextPutAll: topic;
		nextPut: $-;
		print: partition
]

{ #category : 'accessing' }
KafkaPartitionState >> refusedMetadata [

	^ refusedMetadata
]

{ #category : 'accessing' }
KafkaPartitionState >> refusedMetadata: aKafkaMetadata [

	refusedMetadata := aKafkaMetadata
]

{ #category : 'accessing' }
KafkaPartitionState >> retryAt: milliseconds [

	retryTime := retryTime max: milliseconds
]

{ #category : 'initialization' }
KafkaPartitionState >> setTopic: aString partition: index [

	topic := aString.
	partition := index
]

{ #category : 'accessing' }
KafkaPartitionState >> topic [

	^ topic
]
