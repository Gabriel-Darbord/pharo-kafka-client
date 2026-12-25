"
I am the part MetadataResponseBroker of KafkaMetadataResponse. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/MetadataResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaMetadataResponseBroker',
	#superclass : 'KafkaStruct',
	#instVars : [
		'nodeId',
		'host',
		'port',
		'rack'
	],
	#category : 'Kafka-Messages-Metadata',
	#package : 'Kafka-Messages',
	#tag : 'Metadata'
}

{ #category : 'accessing' }
KafkaMetadataResponseBroker >> host [
	"The broker hostname."

	^ host
]

{ #category : 'accessing' }
KafkaMetadataResponseBroker >> host: anObject [

	host := anObject
]

{ #category : 'initialization' }
KafkaMetadataResponseBroker >> initialize [

	super initialize.
	nodeId := 0.
	host := ''.
	port := 0
]

{ #category : 'accessing' }
KafkaMetadataResponseBroker >> nodeId [
	"The broker ID."

	^ nodeId
]

{ #category : 'accessing' }
KafkaMetadataResponseBroker >> nodeId: anObject [

	nodeId := anObject
]

{ #category : 'accessing' }
KafkaMetadataResponseBroker >> port [
	"The broker port."

	^ port
]

{ #category : 'accessing' }
KafkaMetadataResponseBroker >> port: anObject [

	port := anObject
]

{ #category : 'accessing' }
KafkaMetadataResponseBroker >> rack [
	"The rack of the broker, or null if it has not been assigned to a rack."

	^ rack
]

{ #category : 'accessing' }
KafkaMetadataResponseBroker >> rack: anObject [

	rack := anObject
]

{ #category : 'reading' }
KafkaMetadataResponseBroker >> readFrom: aReader version: version [

	nodeId := aReader int32.
	host := aReader string.
	port := aReader int32.
	version >= 1 ifTrue: [ rack := aReader nullableString ].
	self readTagsFrom: aReader version: version
]

{ #category : 'writing' }
KafkaMetadataResponseBroker >> writeOn: aWriter version: version [

	aWriter int32: nodeId.
	aWriter string: host.
	aWriter int32: port.
	version >= 1 ifTrue: [ aWriter nullableString: rack ].
	self writeTagsOn: aWriter version: version
]
