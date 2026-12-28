"
I am the part AlterConfigsResource of KafkaIncrementalAlterConfigsRequest. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/IncrementalAlterConfigsRequest.json. Do not change me by hand.
"
Class {
	#name : 'KafkaIncrementalAlterConfigsRequestAlterConfigsResource',
	#superclass : 'KafkaStruct',
	#instVars : [
		'resourceType',
		'resourceName',
		'configs'
	],
	#category : 'Kafka-Messages-IncrementalAlterConfigs',
	#package : 'Kafka-Messages',
	#tag : 'IncrementalAlterConfigs'
}

{ #category : 'accessing' }
KafkaIncrementalAlterConfigsRequestAlterConfigsResource >> configs [
	"The configurations."

	^ configs
]

{ #category : 'accessing' }
KafkaIncrementalAlterConfigsRequestAlterConfigsResource >> configs: anObject [

	configs := anObject
]

{ #category : 'initialization' }
KafkaIncrementalAlterConfigsRequestAlterConfigsResource >> initialize [

	super initialize.
	resourceType := 0.
	resourceName := ''.
	configs := #(  )
]

{ #category : 'reading' }
KafkaIncrementalAlterConfigsRequestAlterConfigsResource >> readFrom: aReader version: version [

	resourceType := aReader int8.
	resourceName := aReader string.
	configs := aReader arrayOf: [ KafkaIncrementalAlterConfigsRequestAlterableConfig readFrom: aReader version: version ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaIncrementalAlterConfigsRequestAlterConfigsResource >> resourceName [
	"The resource name."

	^ resourceName
]

{ #category : 'accessing' }
KafkaIncrementalAlterConfigsRequestAlterConfigsResource >> resourceName: anObject [

	resourceName := anObject
]

{ #category : 'accessing' }
KafkaIncrementalAlterConfigsRequestAlterConfigsResource >> resourceType [
	"The resource type."

	^ resourceType
]

{ #category : 'accessing' }
KafkaIncrementalAlterConfigsRequestAlterConfigsResource >> resourceType: anObject [

	resourceType := anObject
]

{ #category : 'writing' }
KafkaIncrementalAlterConfigsRequestAlterConfigsResource >> writeOn: aWriter version: version [

	aWriter int8: resourceType.
	aWriter string: resourceName.
	aWriter array: configs do: [ :each | each writeOn: aWriter version: version ].
	self writeTagsOn: aWriter version: version
]
