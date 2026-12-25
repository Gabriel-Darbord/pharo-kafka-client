"
I am the part Coordinator of KafkaFindCoordinatorResponse. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/FindCoordinatorResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaFindCoordinatorResponseCoordinator',
	#superclass : 'KafkaStruct',
	#instVars : [
		'key',
		'nodeId',
		'host',
		'port',
		'errorCode',
		'errorMessage'
	],
	#category : 'Kafka-Messages-FindCoordinator',
	#package : 'Kafka-Messages',
	#tag : 'FindCoordinator'
}

{ #category : 'accessing' }
KafkaFindCoordinatorResponseCoordinator >> errorCode [
	"The error code, or 0 if there was no error."

	^ errorCode
]

{ #category : 'accessing' }
KafkaFindCoordinatorResponseCoordinator >> errorCode: anObject [

	errorCode := anObject
]

{ #category : 'accessing' }
KafkaFindCoordinatorResponseCoordinator >> errorMessage [
	"The error message, or null if there was no error."

	^ errorMessage
]

{ #category : 'accessing' }
KafkaFindCoordinatorResponseCoordinator >> errorMessage: anObject [

	errorMessage := anObject
]

{ #category : 'accessing' }
KafkaFindCoordinatorResponseCoordinator >> host [
	"The host name."

	^ host
]

{ #category : 'accessing' }
KafkaFindCoordinatorResponseCoordinator >> host: anObject [

	host := anObject
]

{ #category : 'initialization' }
KafkaFindCoordinatorResponseCoordinator >> initialize [

	super initialize.
	key := ''.
	nodeId := 0.
	host := ''.
	port := 0.
	errorCode := 0.
	errorMessage := ''
]

{ #category : 'accessing' }
KafkaFindCoordinatorResponseCoordinator >> key [
	"The coordinator key."

	^ key
]

{ #category : 'accessing' }
KafkaFindCoordinatorResponseCoordinator >> key: anObject [

	key := anObject
]

{ #category : 'accessing' }
KafkaFindCoordinatorResponseCoordinator >> nodeId [
	"The node id."

	^ nodeId
]

{ #category : 'accessing' }
KafkaFindCoordinatorResponseCoordinator >> nodeId: anObject [

	nodeId := anObject
]

{ #category : 'accessing' }
KafkaFindCoordinatorResponseCoordinator >> port [
	"The port."

	^ port
]

{ #category : 'accessing' }
KafkaFindCoordinatorResponseCoordinator >> port: anObject [

	port := anObject
]

{ #category : 'reading' }
KafkaFindCoordinatorResponseCoordinator >> readFrom: aReader version: version [

	key := aReader string.
	nodeId := aReader int32.
	host := aReader string.
	port := aReader int32.
	errorCode := aReader int16.
	errorMessage := aReader nullableString.
	self readTagsFrom: aReader version: version
]

{ #category : 'writing' }
KafkaFindCoordinatorResponseCoordinator >> writeOn: aWriter version: version [

	aWriter string: key.
	aWriter int32: nodeId.
	aWriter string: host.
	aWriter int32: port.
	aWriter int16: errorCode.
	aWriter nullableString: errorMessage.
	self writeTagsOn: aWriter version: version
]
