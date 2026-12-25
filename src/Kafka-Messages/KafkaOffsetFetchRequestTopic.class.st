"
I am the part OffsetFetchRequestTopic of KafkaOffsetFetchRequest. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/OffsetFetchRequest.json. Do not change me by hand.
"
Class {
	#name : 'KafkaOffsetFetchRequestTopic',
	#superclass : 'KafkaStruct',
	#instVars : [
		'name',
		'partitionIndexes'
	],
	#category : 'Kafka-Messages-OffsetFetch',
	#package : 'Kafka-Messages',
	#tag : 'OffsetFetch'
}

{ #category : 'initialization' }
KafkaOffsetFetchRequestTopic >> initialize [

	super initialize.
	name := ''.
	partitionIndexes := #(  )
]

{ #category : 'accessing' }
KafkaOffsetFetchRequestTopic >> name [
	"The topic name."

	^ name
]

{ #category : 'accessing' }
KafkaOffsetFetchRequestTopic >> name: anObject [

	name := anObject
]

{ #category : 'accessing' }
KafkaOffsetFetchRequestTopic >> partitionIndexes [
	"The partition indexes we would like to fetch offsets for."

	^ partitionIndexes
]

{ #category : 'accessing' }
KafkaOffsetFetchRequestTopic >> partitionIndexes: anObject [

	partitionIndexes := anObject
]

{ #category : 'reading' }
KafkaOffsetFetchRequestTopic >> readFrom: aReader version: version [

	name := aReader string.
	partitionIndexes := aReader arrayOf: [ aReader int32 ].
	self readTagsFrom: aReader version: version
]

{ #category : 'writing' }
KafkaOffsetFetchRequestTopic >> writeOn: aWriter version: version [

	aWriter string: name.
	aWriter array: partitionIndexes do: [ :each | aWriter int32: each ].
	self writeTagsOn: aWriter version: version
]
