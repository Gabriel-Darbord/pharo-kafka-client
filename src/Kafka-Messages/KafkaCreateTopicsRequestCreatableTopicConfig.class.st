"
I am the part CreatableTopicConfig of KafkaCreateTopicsRequest. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/CreateTopicsRequest.json. Do not change me by hand.
"
Class {
	#name : 'KafkaCreateTopicsRequestCreatableTopicConfig',
	#superclass : 'KafkaStruct',
	#instVars : [
		'name',
		'value'
	],
	#category : 'Kafka-Messages-CreateTopics',
	#package : 'Kafka-Messages',
	#tag : 'CreateTopics'
}

{ #category : 'initialization' }
KafkaCreateTopicsRequestCreatableTopicConfig >> initialize [

	super initialize.
	name := ''.
	value := ''
]

{ #category : 'accessing' }
KafkaCreateTopicsRequestCreatableTopicConfig >> name [
	"The configuration name."

	^ name
]

{ #category : 'accessing' }
KafkaCreateTopicsRequestCreatableTopicConfig >> name: anObject [

	name := anObject
]

{ #category : 'reading' }
KafkaCreateTopicsRequestCreatableTopicConfig >> readFrom: aReader version: version [

	name := aReader string.
	value := aReader nullableString.
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaCreateTopicsRequestCreatableTopicConfig >> value [
	"The configuration value."

	^ value
]

{ #category : 'accessing' }
KafkaCreateTopicsRequestCreatableTopicConfig >> value: anObject [

	value := anObject
]

{ #category : 'writing' }
KafkaCreateTopicsRequestCreatableTopicConfig >> writeOn: aWriter version: version [

	aWriter string: name.
	aWriter nullableString: value.
	self writeTagsOn: aWriter version: version
]
