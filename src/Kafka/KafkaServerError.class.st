"
I am signaled when a broker answers with an error. #errorCode says which one.

```
[ administration createTopic: 'greetings' partitions: 3 ]
	on: KafkaServerError
	do: [ :error | error name = 'TOPIC_ALREADY_EXISTS' ifFalse: [ error pass ] ]
```
"
Class {
	#name : 'KafkaServerError',
	#superclass : 'KafkaError',
	#instVars : [
		'errorCode'
	],
	#category : 'Kafka-Errors',
	#package : 'Kafka',
	#tag : 'Errors'
}

{ #category : 'instance creation' }
KafkaServerError class >> code: anInteger [

	^ self code: anInteger text: nil
]

{ #category : 'instance creation' }
KafkaServerError class >> code: anInteger text: aStringOrNil [
	"The broker can add a text of its own."

	^ self new setCode: (KafkaErrorCode at: anInteger) text: aStringOrNil
]

{ #category : 'signaling' }
KafkaServerError class >> signalCode: anInteger [
	"0 is no error."

	self signalCode: anInteger text: nil
]

{ #category : 'signaling' }
KafkaServerError class >> signalCode: anInteger text: aStringOrNil [

	anInteger = 0 ifFalse: [ (self code: anInteger text: aStringOrNil) signal ]
]

{ #category : 'accessing' }
KafkaServerError >> code [

	^ errorCode code
]

{ #category : 'accessing' }
KafkaServerError >> errorCode [

	^ errorCode
]

{ #category : 'testing' }
KafkaServerError >> isInstanceIdTaken [
	"UNRELEASED_INSTANCE_ID: the coordinator has not heard that the member with this name is gone."

	^ self code = 111
]

{ #category : 'testing' }
KafkaServerError >> isMemberEpochStale [
	"STALE_MEMBER_EPOCH, which old versions of a commit in a transaction call ILLEGAL_GENERATION: the member gets the new epoch with its next sign of life."

	^ #( 22 113 ) includes: self code
]

{ #category : 'testing' }
KafkaServerError >> isMemberLost [
	"UNKNOWN_MEMBER_ID or FENCED_MEMBER_EPOCH: a member of a group has to give up its partitions and to join again."

	^ #( 25 110 ) includes: self code
]

{ #category : 'testing' }
KafkaServerError >> isMetadataStale [

	^ errorCode isMetadataStale
]

{ #category : 'testing' }
KafkaServerError >> isOffsetOutOfRange [

	^ self code = 1
]

{ #category : 'testing' }
KafkaServerError >> isRetriable [

	^ errorCode isRetriable or: [ self isMemberEpochStale ]
]

{ #category : 'accessing' }
KafkaServerError >> name [
	"As Apache Kafka writes it, 'NOT_LEADER_OR_FOLLOWER' for example."

	^ errorCode name
]

{ #category : 'initialization' }
KafkaServerError >> setCode: aKafkaErrorCode text: aStringOrNil [

	errorCode := aKafkaErrorCode.
	self messageText: ('{1}: {2}' format: {
				 errorCode name.
				 (aStringOrNil isEmptyOrNil
					  ifTrue: [ errorCode message ]
					  ifFalse: [ aStringOrNil ]) })
]
