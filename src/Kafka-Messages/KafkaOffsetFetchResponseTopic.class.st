"
I am the part OffsetFetchResponseTopic of KafkaOffsetFetchResponse. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/OffsetFetchResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaOffsetFetchResponseTopic',
	#superclass : 'KafkaStruct',
	#instVars : [
		'name',
		'partitions'
	],
	#category : 'Kafka-Messages-OffsetFetch',
	#package : 'Kafka-Messages',
	#tag : 'OffsetFetch'
}

{ #category : 'initialization' }
KafkaOffsetFetchResponseTopic >> initialize [

	super initialize.
	name := ''.
	partitions := #(  )
]

{ #category : 'accessing' }
KafkaOffsetFetchResponseTopic >> name [
	"The topic name."

	^ name
]

{ #category : 'accessing' }
KafkaOffsetFetchResponseTopic >> name: anObject [

	name := anObject
]

{ #category : 'accessing' }
KafkaOffsetFetchResponseTopic >> partitions [
	"The responses per partition."

	^ partitions
]

{ #category : 'accessing' }
KafkaOffsetFetchResponseTopic >> partitions: anObject [

	partitions := anObject
]

{ #category : 'reading' }
KafkaOffsetFetchResponseTopic >> readFrom: aReader version: version [

	name := aReader string.
	partitions := aReader arrayOf: [ KafkaOffsetFetchResponsePartition readFrom: aReader version: version ].
	self readTagsFrom: aReader version: version
]

{ #category : 'writing' }
KafkaOffsetFetchResponseTopic >> writeOn: aWriter version: version [

	aWriter string: name.
	aWriter array: partitions do: [ :each | each writeOn: aWriter version: version ].
	self writeTagsOn: aWriter version: version
]
