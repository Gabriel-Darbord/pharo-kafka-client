"
I am the part DescribeConfigsResult of KafkaDescribeConfigsResponse. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/DescribeConfigsResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaDescribeConfigsResponseResult',
	#superclass : 'KafkaStruct',
	#instVars : [
		'errorCode',
		'errorMessage',
		'resourceType',
		'resourceName',
		'configs'
	],
	#category : 'Kafka-Messages-DescribeConfigs',
	#package : 'Kafka-Messages',
	#tag : 'DescribeConfigs'
}

{ #category : 'accessing' }
KafkaDescribeConfigsResponseResult >> configs [
	"Each listed configuration."

	^ configs
]

{ #category : 'accessing' }
KafkaDescribeConfigsResponseResult >> configs: anObject [

	configs := anObject
]

{ #category : 'accessing' }
KafkaDescribeConfigsResponseResult >> errorCode [
	"The error code, or 0 if we were able to successfully describe the configurations."

	^ errorCode
]

{ #category : 'accessing' }
KafkaDescribeConfigsResponseResult >> errorCode: anObject [

	errorCode := anObject
]

{ #category : 'accessing' }
KafkaDescribeConfigsResponseResult >> errorMessage [
	"The error message, or null if we were able to successfully describe the configurations."

	^ errorMessage
]

{ #category : 'accessing' }
KafkaDescribeConfigsResponseResult >> errorMessage: anObject [

	errorMessage := anObject
]

{ #category : 'initialization' }
KafkaDescribeConfigsResponseResult >> initialize [

	super initialize.
	errorCode := 0.
	errorMessage := ''.
	resourceType := 0.
	resourceName := ''.
	configs := #(  )
]

{ #category : 'reading' }
KafkaDescribeConfigsResponseResult >> readFrom: aReader version: version [

	errorCode := aReader int16.
	errorMessage := aReader nullableString.
	resourceType := aReader int8.
	resourceName := aReader string.
	configs := aReader arrayOf: [ KafkaDescribeConfigsResponseResourceResult readFrom: aReader version: version ].
	self readTagsFrom: aReader version: version
]

{ #category : 'accessing' }
KafkaDescribeConfigsResponseResult >> resourceName [
	"The resource name."

	^ resourceName
]

{ #category : 'accessing' }
KafkaDescribeConfigsResponseResult >> resourceName: anObject [

	resourceName := anObject
]

{ #category : 'accessing' }
KafkaDescribeConfigsResponseResult >> resourceType [
	"The resource type."

	^ resourceType
]

{ #category : 'accessing' }
KafkaDescribeConfigsResponseResult >> resourceType: anObject [

	resourceType := anObject
]

{ #category : 'writing' }
KafkaDescribeConfigsResponseResult >> writeOn: aWriter version: version [

	aWriter int16: errorCode.
	aWriter nullableString: errorMessage.
	aWriter int8: resourceType.
	aWriter string: resourceName.
	aWriter array: configs do: [ :each | each writeOn: aWriter version: version ].
	self writeTagsOn: aWriter version: version
]
