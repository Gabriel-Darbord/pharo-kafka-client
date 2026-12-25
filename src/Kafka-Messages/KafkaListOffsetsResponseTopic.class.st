"
I am the part ListOffsetsTopicResponse of KafkaListOffsetsResponse. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/ListOffsetsResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaListOffsetsResponseTopic',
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
KafkaListOffsetsResponseTopic >> initialize [

	super initialize.
	name := ''.
	partitions := #(  )
]

{ #category : 'accessing' }
KafkaListOffsetsResponseTopic >> name [
	"The topic name."

	^ name
]

{ #category : 'accessing' }
KafkaListOffsetsResponseTopic >> name: anObject [

	name := anObject
]

{ #category : 'accessing' }
KafkaListOffsetsResponseTopic >> partitions [
	"Each partition in the response."

	^ partitions
]

{ #category : 'accessing' }
KafkaListOffsetsResponseTopic >> partitions: anObject [

	partitions := anObject
]

{ #category : 'reading' }
KafkaListOffsetsResponseTopic >> readFrom: aReader version: version [

	name := aReader string.
	partitions := aReader arrayOf: [ KafkaListOffsetsResponsePartition readFrom: aReader version: version ].
	self readTagsFrom: aReader version: version
]

{ #category : 'writing' }
KafkaListOffsetsResponseTopic >> writeOn: aWriter version: version [

	aWriter string: name.
	aWriter array: partitions do: [ :each | each writeOn: aWriter version: version ].
	self writeTagsOn: aWriter version: version
]
