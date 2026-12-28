"
I am the part DescribeConfigsResource of KafkaDescribeConfigsRequest. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/DescribeConfigsRequest.json. Do not change me by hand.
"
Class {
	#name : 'KafkaDescribeConfigsRequestResource',
	#superclass : 'KafkaStruct',
	#instVars : [
		'resourceType',
		'resourceName',
		'configurationKeys'
	],
	#category : 'Kafka-Messages-DescribeConfigs',
	#package : 'Kafka-Messages',
	#tag : 'DescribeConfigs'
}

{ #category : 'accessing' }
KafkaDescribeConfigsRequestResource >> configurationKeys [
	"The configuration keys to list, or null to list all configuration keys."

	^ configurationKeys
]

{ #category : 'accessing' }
KafkaDescribeConfigsRequestResource >> configurationKeys: anObject [

	configurationKeys := anObject
]

{ #category : 'initialization' }
KafkaDescribeConfigsRequestResource >> initialize [

	super initialize.
	resourceType := 0.
	resourceName := ''.
	configurationKeys := #(  )
]

{ #category : 'reading' }
KafkaDescribeConfigsRequestResource >> readFrom: aReader version: version [

	resourceType := aReader int8.
	resourceName := aReader string.
	configurationKeys := aReader nullableArrayOf: [ aReader string ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaDescribeConfigsRequestResource >> resourceName [
	"The resource name."

	^ resourceName
]

{ #category : 'accessing' }
KafkaDescribeConfigsRequestResource >> resourceName: anObject [

	resourceName := anObject
]

{ #category : 'accessing' }
KafkaDescribeConfigsRequestResource >> resourceType [
	"The resource type."

	^ resourceType
]

{ #category : 'accessing' }
KafkaDescribeConfigsRequestResource >> resourceType: anObject [

	resourceType := anObject
]

{ #category : 'writing' }
KafkaDescribeConfigsRequestResource >> writeOn: aWriter version: version [

	aWriter int8: resourceType.
	aWriter string: resourceName.
	aWriter nullableArray: configurationKeys do: [ :each | aWriter string: each ].
	self writeTagsOn: aWriter version: version
]
