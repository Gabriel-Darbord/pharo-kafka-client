"
I am the part DeleteTopicState of KafkaDeleteTopicsRequest. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/DeleteTopicsRequest.json. Do not change me by hand.
"
Class {
	#name : 'KafkaDeleteTopicsRequestDeleteTopicState',
	#superclass : 'KafkaStruct',
	#instVars : [
		'name',
		'topicId'
	],
	#category : 'Kafka-Messages-DeleteTopics',
	#package : 'Kafka-Messages',
	#tag : 'DeleteTopics'
}

{ #category : 'initialization' }
KafkaDeleteTopicsRequestDeleteTopicState >> initialize [

	super initialize.
	topicId := UUID nilUUID
]

{ #category : 'accessing' }
KafkaDeleteTopicsRequestDeleteTopicState >> name [
	"The topic name."

	^ name
]

{ #category : 'accessing' }
KafkaDeleteTopicsRequestDeleteTopicState >> name: anObject [

	name := anObject
]

{ #category : 'reading' }
KafkaDeleteTopicsRequestDeleteTopicState >> readFrom: aReader version: version [

	name := aReader nullableString.
	topicId := aReader uuid.
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaDeleteTopicsRequestDeleteTopicState >> topicId [
	"The unique topic ID."

	^ topicId
]

{ #category : 'accessing' }
KafkaDeleteTopicsRequestDeleteTopicState >> topicId: anObject [

	topicId := anObject
]

{ #category : 'writing' }
KafkaDeleteTopicsRequestDeleteTopicState >> writeOn: aWriter version: version [

	aWriter nullableString: name.
	aWriter uuid: topicId.
	self writeTagsOn: aWriter version: version
]
