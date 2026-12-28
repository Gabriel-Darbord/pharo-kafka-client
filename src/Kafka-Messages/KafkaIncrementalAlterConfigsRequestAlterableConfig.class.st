"
I am the part AlterableConfig of KafkaIncrementalAlterConfigsRequest. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/IncrementalAlterConfigsRequest.json. Do not change me by hand.
"
Class {
	#name : 'KafkaIncrementalAlterConfigsRequestAlterableConfig',
	#superclass : 'KafkaStruct',
	#instVars : [
		'name',
		'configOperation',
		'value'
	],
	#category : 'Kafka-Messages-IncrementalAlterConfigs',
	#package : 'Kafka-Messages',
	#tag : 'IncrementalAlterConfigs'
}

{ #category : 'accessing' }
KafkaIncrementalAlterConfigsRequestAlterableConfig >> configOperation [
	"The type (Set, Delete, Append, Subtract) of operation."

	^ configOperation
]

{ #category : 'accessing' }
KafkaIncrementalAlterConfigsRequestAlterableConfig >> configOperation: anObject [

	configOperation := anObject
]

{ #category : 'initialization' }
KafkaIncrementalAlterConfigsRequestAlterableConfig >> initialize [

	super initialize.
	name := ''.
	configOperation := 0.
	value := ''
]

{ #category : 'accessing' }
KafkaIncrementalAlterConfigsRequestAlterableConfig >> name [
	"The configuration key name."

	^ name
]

{ #category : 'accessing' }
KafkaIncrementalAlterConfigsRequestAlterableConfig >> name: anObject [

	name := anObject
]

{ #category : 'reading' }
KafkaIncrementalAlterConfigsRequestAlterableConfig >> readFrom: aReader version: version [

	name := aReader string.
	configOperation := aReader int8.
	value := aReader nullableString.
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaIncrementalAlterConfigsRequestAlterableConfig >> value [
	"The value to set for the configuration key."

	^ value
]

{ #category : 'accessing' }
KafkaIncrementalAlterConfigsRequestAlterableConfig >> value: anObject [

	value := anObject
]

{ #category : 'writing' }
KafkaIncrementalAlterConfigsRequestAlterableConfig >> writeOn: aWriter version: version [

	aWriter string: name.
	aWriter int8: configOperation.
	aWriter nullableString: value.
	self writeTagsOn: aWriter version: version
]
