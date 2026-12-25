"
I am the part NodeEndpoint of KafkaFetchResponse. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/FetchResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaFetchResponseNodeEndpoint',
	#superclass : 'KafkaStruct',
	#instVars : [
		'nodeId',
		'host',
		'port',
		'rack'
	],
	#category : 'Kafka-Messages-Fetch',
	#package : 'Kafka-Messages',
	#tag : 'Fetch'
}

{ #category : 'accessing' }
KafkaFetchResponseNodeEndpoint >> host [
	"The node's hostname."

	^ host
]

{ #category : 'accessing' }
KafkaFetchResponseNodeEndpoint >> host: anObject [

	host := anObject
]

{ #category : 'initialization' }
KafkaFetchResponseNodeEndpoint >> initialize [

	super initialize.
	nodeId := 0.
	host := ''.
	port := 0
]

{ #category : 'accessing' }
KafkaFetchResponseNodeEndpoint >> nodeId [
	"The ID of the associated node."

	^ nodeId
]

{ #category : 'accessing' }
KafkaFetchResponseNodeEndpoint >> nodeId: anObject [

	nodeId := anObject
]

{ #category : 'accessing' }
KafkaFetchResponseNodeEndpoint >> port [
	"The node's port."

	^ port
]

{ #category : 'accessing' }
KafkaFetchResponseNodeEndpoint >> port: anObject [

	port := anObject
]

{ #category : 'accessing' }
KafkaFetchResponseNodeEndpoint >> rack [
	"The rack of the node, or null if it has not been assigned to a rack."

	^ rack
]

{ #category : 'accessing' }
KafkaFetchResponseNodeEndpoint >> rack: anObject [

	rack := anObject
]

{ #category : 'reading' }
KafkaFetchResponseNodeEndpoint >> readFrom: aReader version: version [

	nodeId := aReader int32.
	host := aReader string.
	port := aReader int32.
	rack := aReader nullableString.
	self readTagsFrom: aReader version: version
]

{ #category : 'writing' }
KafkaFetchResponseNodeEndpoint >> writeOn: aWriter version: version [

	aWriter int32: nodeId.
	aWriter string: host.
	aWriter int32: port.
	aWriter nullableString: rack.
	self writeTagsOn: aWriter version: version
]
