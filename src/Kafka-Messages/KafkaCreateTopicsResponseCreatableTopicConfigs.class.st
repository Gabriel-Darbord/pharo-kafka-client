"
I am the part CreatableTopicConfigs of KafkaCreateTopicsResponse. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/CreateTopicsResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaCreateTopicsResponseCreatableTopicConfigs',
	#superclass : 'KafkaStruct',
	#instVars : [
		'name',
		'value',
		'readOnly',
		'configSource',
		'isSensitive'
	],
	#category : 'Kafka-Messages-CreateTopics',
	#package : 'Kafka-Messages',
	#tag : 'CreateTopics'
}

{ #category : 'accessing' }
KafkaCreateTopicsResponseCreatableTopicConfigs >> configSource [
	"The configuration source."

	^ configSource
]

{ #category : 'accessing' }
KafkaCreateTopicsResponseCreatableTopicConfigs >> configSource: anObject [

	configSource := anObject
]

{ #category : 'initialization' }
KafkaCreateTopicsResponseCreatableTopicConfigs >> initialize [

	super initialize.
	name := ''.
	value := ''.
	readOnly := false.
	configSource := -1.
	isSensitive := false
]

{ #category : 'accessing' }
KafkaCreateTopicsResponseCreatableTopicConfigs >> isSensitive [
	"True if this configuration is sensitive."

	^ isSensitive
]

{ #category : 'accessing' }
KafkaCreateTopicsResponseCreatableTopicConfigs >> isSensitive: anObject [

	isSensitive := anObject
]

{ #category : 'accessing' }
KafkaCreateTopicsResponseCreatableTopicConfigs >> name [
	"The configuration name."

	^ name
]

{ #category : 'accessing' }
KafkaCreateTopicsResponseCreatableTopicConfigs >> name: anObject [

	name := anObject
]

{ #category : 'reading' }
KafkaCreateTopicsResponseCreatableTopicConfigs >> readFrom: aReader version: version [

	name := aReader string.
	value := aReader nullableString.
	readOnly := aReader boolean.
	configSource := aReader int8.
	isSensitive := aReader boolean.
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaCreateTopicsResponseCreatableTopicConfigs >> readOnly [
	"True if the configuration is read-only."

	^ readOnly
]

{ #category : 'accessing' }
KafkaCreateTopicsResponseCreatableTopicConfigs >> readOnly: anObject [

	readOnly := anObject
]

{ #category : 'accessing' }
KafkaCreateTopicsResponseCreatableTopicConfigs >> value [
	"The configuration value."

	^ value
]

{ #category : 'accessing' }
KafkaCreateTopicsResponseCreatableTopicConfigs >> value: anObject [

	value := anObject
]

{ #category : 'writing' }
KafkaCreateTopicsResponseCreatableTopicConfigs >> writeOn: aWriter version: version [

	aWriter string: name.
	aWriter nullableString: value.
	aWriter boolean: readOnly.
	aWriter int8: configSource.
	aWriter boolean: isSensitive.
	self writeTagsOn: aWriter version: version
]
