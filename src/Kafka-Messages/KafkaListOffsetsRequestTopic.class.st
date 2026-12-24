"
I am the part ListOffsetsTopic of KafkaListOffsetsRequest. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/ListOffsetsRequest.json. Do not change me by hand.
"
Class {
	#name : 'KafkaListOffsetsRequestTopic',
	#superclass : 'KafkaStruct',
	#instVars : [
		'name',
		'partitions'
	],
	#category : 'Kafka-Messages-ListOffsets',
	#package : 'Kafka-Messages',
	#tag : 'ListOffsets'
}

{ #category : 'initialization' }
KafkaListOffsetsRequestTopic >> initialize [

	super initialize.
	name := ''.
	partitions := #(  )
]

{ #category : 'accessing' }
KafkaListOffsetsRequestTopic >> name [
	"The topic name."

	^ name
]

{ #category : 'accessing' }
KafkaListOffsetsRequestTopic >> name: anObject [

	name := anObject
]

{ #category : 'accessing' }
KafkaListOffsetsRequestTopic >> partitions [
	"Each partition in the request."

	^ partitions
]

{ #category : 'accessing' }
KafkaListOffsetsRequestTopic >> partitions: anObject [

	partitions := anObject
]

{ #category : 'reading' }
KafkaListOffsetsRequestTopic >> readFrom: aReader version: version [

	name := aReader string.
	partitions := aReader arrayOf: [ KafkaListOffsetsRequestPartition readFrom: aReader version: version ].
	self readTagsFrom: aReader version: version
]

{ #category : 'writing' }
KafkaListOffsetsRequestTopic >> writeOn: aWriter version: version [

	aWriter string: name.
	aWriter array: partitions do: [ :each | each writeOn: aWriter version: version ].
	self writeTagsOn: aWriter version: version
]
