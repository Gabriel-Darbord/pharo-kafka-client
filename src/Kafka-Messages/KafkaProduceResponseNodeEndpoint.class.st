"
I am the part NodeEndpoint of KafkaProduceResponse. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/ProduceResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaProduceResponseNodeEndpoint',
	#superclass : 'KafkaStruct',
	#instVars : [
		'nodeId',
		'host',
		'port',
		'rack'
	],
	#category : 'Kafka-Messages-Produce',
	#package : 'Kafka-Messages',
	#tag : 'Produce'
}

{ #category : 'accessing' }
KafkaProduceResponseNodeEndpoint >> host [
	"The node's hostname."

	^ host
]

{ #category : 'accessing' }
KafkaProduceResponseNodeEndpoint >> host: anObject [

	host := anObject
]

{ #category : 'initialization' }
KafkaProduceResponseNodeEndpoint >> initialize [

	super initialize.
	nodeId := 0.
	host := ''.
	port := 0
]

{ #category : 'accessing' }
KafkaProduceResponseNodeEndpoint >> nodeId [
	"The ID of the associated node."

	^ nodeId
]

{ #category : 'accessing' }
KafkaProduceResponseNodeEndpoint >> nodeId: anObject [

	nodeId := anObject
]

{ #category : 'accessing' }
KafkaProduceResponseNodeEndpoint >> port [
	"The node's port."

	^ port
]

{ #category : 'accessing' }
KafkaProduceResponseNodeEndpoint >> port: anObject [

	port := anObject
]

{ #category : 'accessing' }
KafkaProduceResponseNodeEndpoint >> rack [
	"The rack of the node, or null if it has not been assigned to a rack."

	^ rack
]

{ #category : 'accessing' }
KafkaProduceResponseNodeEndpoint >> rack: anObject [

	rack := anObject
]

{ #category : 'reading' }
KafkaProduceResponseNodeEndpoint >> readFrom: aReader version: version [

	nodeId := aReader int32.
	host := aReader string.
	port := aReader int32.
	rack := aReader nullableString.
	self readTagsFrom: aReader version: version
]

{ #category : 'writing' }
KafkaProduceResponseNodeEndpoint >> writeOn: aWriter version: version [

	aWriter int32: nodeId.
	aWriter string: host.
	aWriter int32: port.
	aWriter nullableString: rack.
	self writeTagsOn: aWriter version: version
]
