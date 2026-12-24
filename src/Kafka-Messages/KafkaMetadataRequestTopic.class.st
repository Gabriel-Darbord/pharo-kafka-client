"
I am the part MetadataRequestTopic of KafkaMetadataRequest. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/MetadataRequest.json. Do not change me by hand.
"
Class {
	#name : 'KafkaMetadataRequestTopic',
	#superclass : 'KafkaStruct',
	#instVars : [
		'topicId',
		'name'
	],
	#category : 'Kafka-Messages-Metadata',
	#package : 'Kafka-Messages',
	#tag : 'Metadata'
}

{ #category : 'initialization' }
KafkaMetadataRequestTopic >> initialize [

	super initialize.
	topicId := UUID nilUUID.
	name := ''
]

{ #category : 'accessing' }
KafkaMetadataRequestTopic >> name [
	"The topic name."

	^ name
]

{ #category : 'accessing' }
KafkaMetadataRequestTopic >> name: anObject [

	name := anObject
]

{ #category : 'reading' }
KafkaMetadataRequestTopic >> readFrom: aReader version: version [

	version >= 10 ifTrue: [ topicId := aReader uuid ].
	name := aReader nullableString.
	(version >= 10 or: [ name isNotNil ]) ifFalse: [ aReader missing: 'name' ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaMetadataRequestTopic >> topicId [
	"The topic id."

	^ topicId
]

{ #category : 'accessing' }
KafkaMetadataRequestTopic >> topicId: anObject [

	topicId := anObject
]

{ #category : 'writing' }
KafkaMetadataRequestTopic >> writeOn: aWriter version: version [

	version >= 10 ifTrue: [ aWriter uuid: topicId ].
	(version >= 10 or: [ name isNotNil ]) ifFalse: [ self refuse: 'nil as name' version: version ].
	aWriter nullableString: name.
	self writeTagsOn: aWriter version: version
]
