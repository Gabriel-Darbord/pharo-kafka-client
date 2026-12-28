"
I am the part CreatePartitionsTopic of KafkaCreatePartitionsRequest. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/CreatePartitionsRequest.json. Do not change me by hand.
"
Class {
	#name : 'KafkaCreatePartitionsRequestTopic',
	#superclass : 'KafkaStruct',
	#instVars : [
		'name',
		'count',
		'assignments'
	],
	#category : 'Kafka-Messages-CreatePartitions',
	#package : 'Kafka-Messages',
	#tag : 'CreatePartitions'
}

{ #category : 'accessing' }
KafkaCreatePartitionsRequestTopic >> assignments [
	"The new partition assignments."

	^ assignments
]

{ #category : 'accessing' }
KafkaCreatePartitionsRequestTopic >> assignments: anObject [

	assignments := anObject
]

{ #category : 'accessing' }
KafkaCreatePartitionsRequestTopic >> count [
	"The new partition count."

	^ count
]

{ #category : 'accessing' }
KafkaCreatePartitionsRequestTopic >> count: anObject [

	count := anObject
]

{ #category : 'initialization' }
KafkaCreatePartitionsRequestTopic >> initialize [

	super initialize.
	name := ''.
	count := 0.
	assignments := #(  )
]

{ #category : 'accessing' }
KafkaCreatePartitionsRequestTopic >> name [
	"The topic name."

	^ name
]

{ #category : 'accessing' }
KafkaCreatePartitionsRequestTopic >> name: anObject [

	name := anObject
]

{ #category : 'reading' }
KafkaCreatePartitionsRequestTopic >> readFrom: aReader version: version [

	name := aReader string.
	count := aReader int32.
	assignments := aReader nullableArrayOf: [ KafkaCreatePartitionsRequestAssignment readFrom: aReader version: version ].
	self readTagsFrom: aReader version: version
]

{ #category : 'writing' }
KafkaCreatePartitionsRequestTopic >> writeOn: aWriter version: version [

	aWriter string: name.
	aWriter int32: count.
	aWriter nullableArray: assignments do: [ :each | each writeOn: aWriter version: version ].
	self writeTagsOn: aWriter version: version
]
