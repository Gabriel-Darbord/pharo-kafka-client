"
I am the part AddPartitionsToTxnTopicResult of KafkaAddPartitionsToTxnResponse. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/AddPartitionsToTxnResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaAddPartitionsToTxnResponseTopicResult',
	#superclass : 'KafkaStruct',
	#instVars : [
		'name',
		'resultsByPartition'
	],
	#category : 'Kafka-Messages-AddPartitionsToTxn',
	#package : 'Kafka-Messages',
	#tag : 'AddPartitionsToTxn'
}

{ #category : 'initialization' }
KafkaAddPartitionsToTxnResponseTopicResult >> initialize [

	super initialize.
	name := ''.
	resultsByPartition := #(  )
]

{ #category : 'accessing' }
KafkaAddPartitionsToTxnResponseTopicResult >> name [
	"The topic name."

	^ name
]

{ #category : 'accessing' }
KafkaAddPartitionsToTxnResponseTopicResult >> name: anObject [

	name := anObject
]

{ #category : 'reading' }
KafkaAddPartitionsToTxnResponseTopicResult >> readFrom: aReader version: version [

	name := aReader string.
	resultsByPartition := aReader arrayOf: [ KafkaAddPartitionsToTxnResponsePartitionResult readFrom: aReader version: version ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaAddPartitionsToTxnResponseTopicResult >> resultsByPartition [
	"The results for each partition."

	^ resultsByPartition
]

{ #category : 'accessing' }
KafkaAddPartitionsToTxnResponseTopicResult >> resultsByPartition: anObject [

	resultsByPartition := anObject
]

{ #category : 'writing' }
KafkaAddPartitionsToTxnResponseTopicResult >> writeOn: aWriter version: version [

	aWriter string: name.
	aWriter array: resultsByPartition do: [ :each | each writeOn: aWriter version: version ].
	self writeTagsOn: aWriter version: version
]
