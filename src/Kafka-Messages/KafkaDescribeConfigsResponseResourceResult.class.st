"
I am the part DescribeConfigsResourceResult of KafkaDescribeConfigsResponse. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/DescribeConfigsResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaDescribeConfigsResponseResourceResult',
	#superclass : 'KafkaStruct',
	#instVars : [
		'name',
		'value',
		'readOnly',
		'configSource',
		'isSensitive',
		'synonyms',
		'configType',
		'documentation'
	],
	#category : 'Kafka-Messages-DescribeConfigs',
	#package : 'Kafka-Messages',
	#tag : 'DescribeConfigs'
}

{ #category : 'accessing' }
KafkaDescribeConfigsResponseResourceResult >> configSource [
	"The configuration source."

	^ configSource
]

{ #category : 'accessing' }
KafkaDescribeConfigsResponseResourceResult >> configSource: anObject [

	configSource := anObject
]

{ #category : 'accessing' }
KafkaDescribeConfigsResponseResourceResult >> configType [
	"The configuration data type. Type can be one of the following values - BOOLEAN, STRING, INT, SHORT, LONG, DOUBLE, LIST, CLASS, PASSWORD."

	^ configType
]

{ #category : 'accessing' }
KafkaDescribeConfigsResponseResourceResult >> configType: anObject [

	configType := anObject
]

{ #category : 'accessing' }
KafkaDescribeConfigsResponseResourceResult >> documentation [
	"The configuration documentation."

	^ documentation
]

{ #category : 'accessing' }
KafkaDescribeConfigsResponseResourceResult >> documentation: anObject [

	documentation := anObject
]

{ #category : 'initialization' }
KafkaDescribeConfigsResponseResourceResult >> initialize [

	super initialize.
	name := ''.
	value := ''.
	readOnly := false.
	configSource := -1.
	isSensitive := false.
	synonyms := #(  ).
	configType := 0.
	documentation := ''
]

{ #category : 'accessing' }
KafkaDescribeConfigsResponseResourceResult >> isSensitive [
	"True if this configuration is sensitive."

	^ isSensitive
]

{ #category : 'accessing' }
KafkaDescribeConfigsResponseResourceResult >> isSensitive: anObject [

	isSensitive := anObject
]

{ #category : 'accessing' }
KafkaDescribeConfigsResponseResourceResult >> name [
	"The configuration name."

	^ name
]

{ #category : 'accessing' }
KafkaDescribeConfigsResponseResourceResult >> name: anObject [

	name := anObject
]

{ #category : 'reading' }
KafkaDescribeConfigsResponseResourceResult >> readFrom: aReader version: version [

	name := aReader string.
	value := aReader nullableString.
	readOnly := aReader boolean.
	configSource := aReader int8.
	isSensitive := aReader boolean.
	synonyms := aReader arrayOf: [ KafkaDescribeConfigsResponseSynonym readFrom: aReader version: version ].
	version >= 3 ifTrue: [ configType := aReader int8 ].
	version >= 3 ifTrue: [ documentation := aReader nullableString ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaDescribeConfigsResponseResourceResult >> readOnly [
	"True if the configuration is read-only."

	^ readOnly
]

{ #category : 'accessing' }
KafkaDescribeConfigsResponseResourceResult >> readOnly: anObject [

	readOnly := anObject
]

{ #category : 'accessing' }
KafkaDescribeConfigsResponseResourceResult >> synonyms [
	"The synonyms for this configuration key."

	^ synonyms
]

{ #category : 'accessing' }
KafkaDescribeConfigsResponseResourceResult >> synonyms: anObject [

	synonyms := anObject
]

{ #category : 'accessing' }
KafkaDescribeConfigsResponseResourceResult >> value [
	"The configuration value."

	^ value
]

{ #category : 'accessing' }
KafkaDescribeConfigsResponseResourceResult >> value: anObject [

	value := anObject
]

{ #category : 'writing' }
KafkaDescribeConfigsResponseResourceResult >> writeOn: aWriter version: version [

	aWriter string: name.
	aWriter nullableString: value.
	aWriter boolean: readOnly.
	aWriter int8: configSource.
	aWriter boolean: isSensitive.
	aWriter array: synonyms do: [ :each | each writeOn: aWriter version: version ].
	version >= 3 ifTrue: [ aWriter int8: configType ].
	version >= 3 ifTrue: [ aWriter nullableString: documentation ].
	self writeTagsOn: aWriter version: version
]
