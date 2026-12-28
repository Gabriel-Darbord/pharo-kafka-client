"
I am the part DescribeConfigsSynonym of KafkaDescribeConfigsResponse. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/DescribeConfigsResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaDescribeConfigsResponseSynonym',
	#superclass : 'KafkaStruct',
	#instVars : [
		'name',
		'value',
		'source'
	],
	#category : 'Kafka-Messages-DescribeConfigs',
	#package : 'Kafka-Messages',
	#tag : 'DescribeConfigs'
}

{ #category : 'initialization' }
KafkaDescribeConfigsResponseSynonym >> initialize [

	super initialize.
	name := ''.
	value := ''.
	source := 0
]

{ #category : 'accessing' }
KafkaDescribeConfigsResponseSynonym >> name [
	"The synonym name."

	^ name
]

{ #category : 'accessing' }
KafkaDescribeConfigsResponseSynonym >> name: anObject [

	name := anObject
]

{ #category : 'reading' }
KafkaDescribeConfigsResponseSynonym >> readFrom: aReader version: version [

	name := aReader string.
	value := aReader nullableString.
	source := aReader int8.
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaDescribeConfigsResponseSynonym >> source [
	"The synonym source."

	^ source
]

{ #category : 'accessing' }
KafkaDescribeConfigsResponseSynonym >> source: anObject [

	source := anObject
]

{ #category : 'accessing' }
KafkaDescribeConfigsResponseSynonym >> value [
	"The synonym value."

	^ value
]

{ #category : 'accessing' }
KafkaDescribeConfigsResponseSynonym >> value: anObject [

	value := anObject
]

{ #category : 'writing' }
KafkaDescribeConfigsResponseSynonym >> writeOn: aWriter version: version [

	aWriter string: name.
	aWriter nullableString: value.
	aWriter int8: source.
	self writeTagsOn: aWriter version: version
]
