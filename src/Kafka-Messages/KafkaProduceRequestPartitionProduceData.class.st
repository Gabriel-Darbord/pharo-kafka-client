"
I am the part PartitionProduceData of KafkaProduceRequest. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/ProduceRequest.json. Do not change me by hand.
"
Class {
	#name : 'KafkaProduceRequestPartitionProduceData',
	#superclass : 'KafkaStruct',
	#instVars : [
		'index',
		'records'
	],
	#category : 'Kafka-Messages-Produce',
	#package : 'Kafka-Messages',
	#tag : 'Produce'
}

{ #category : 'accessing' }
KafkaProduceRequestPartitionProduceData >> index [
	"The partition index."

	^ index
]

{ #category : 'accessing' }
KafkaProduceRequestPartitionProduceData >> index: anObject [

	index := anObject
]

{ #category : 'initialization' }
KafkaProduceRequestPartitionProduceData >> initialize [

	super initialize.
	index := 0
]

{ #category : 'reading' }
KafkaProduceRequestPartitionProduceData >> readFrom: aReader version: version [

	index := aReader int32.
	records := aReader nullableBytesValue.
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaProduceRequestPartitionProduceData >> records [
	"The record data to be produced."

	^ records
]

{ #category : 'accessing' }
KafkaProduceRequestPartitionProduceData >> records: anObject [

	records := anObject
]

{ #category : 'writing' }
KafkaProduceRequestPartitionProduceData >> writeOn: aWriter version: version [

	aWriter int32: index.
	aWriter nullableBytesValue: records.
	self writeTagsOn: aWriter version: version
]
