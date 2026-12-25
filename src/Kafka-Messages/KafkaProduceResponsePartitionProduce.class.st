"
I am the part PartitionProduceResponse of KafkaProduceResponse. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/ProduceResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaProduceResponsePartitionProduce',
	#superclass : 'KafkaStruct',
	#instVars : [
		'index',
		'errorCode',
		'baseOffset',
		'logAppendTimeMs',
		'logStartOffset',
		'recordErrors',
		'errorMessage',
		'currentLeader'
	],
	#category : 'Kafka-Messages-Produce',
	#package : 'Kafka-Messages',
	#tag : 'Produce'
}

{ #category : 'accessing' }
KafkaProduceResponsePartitionProduce >> baseOffset [
	"The base offset."

	^ baseOffset
]

{ #category : 'accessing' }
KafkaProduceResponsePartitionProduce >> baseOffset: anObject [

	baseOffset := anObject
]

{ #category : 'accessing' }
KafkaProduceResponsePartitionProduce >> currentLeader [
	"The leader broker that the producer should use for future requests."

	^ currentLeader
]

{ #category : 'accessing' }
KafkaProduceResponsePartitionProduce >> currentLeader: anObject [

	currentLeader := anObject
]

{ #category : 'accessing' }
KafkaProduceResponsePartitionProduce >> errorCode [
	"The error code, or 0 if there was no error."

	^ errorCode
]

{ #category : 'accessing' }
KafkaProduceResponsePartitionProduce >> errorCode: anObject [

	errorCode := anObject
]

{ #category : 'accessing' }
KafkaProduceResponsePartitionProduce >> errorMessage [
	"The global error message summarizing the common root cause of the records that caused the batch to be dropped."

	^ errorMessage
]

{ #category : 'accessing' }
KafkaProduceResponsePartitionProduce >> errorMessage: anObject [

	errorMessage := anObject
]

{ #category : 'accessing' }
KafkaProduceResponsePartitionProduce >> index [
	"The partition index."

	^ index
]

{ #category : 'accessing' }
KafkaProduceResponsePartitionProduce >> index: anObject [

	index := anObject
]

{ #category : 'initialization' }
KafkaProduceResponsePartitionProduce >> initialize [

	super initialize.
	index := 0.
	errorCode := 0.
	baseOffset := 0.
	logAppendTimeMs := -1.
	logStartOffset := -1.
	recordErrors := #(  ).
	currentLeader := KafkaProduceResponseLeaderIdAndEpoch new
]

{ #category : 'accessing' }
KafkaProduceResponsePartitionProduce >> logAppendTimeMs [
	"The timestamp returned by broker after appending the messages. If CreateTime is used for the topic, the timestamp will be -1. If LogAppendTime is used for the topic, the timestamp will be the broker local time when the messages are appended."

	^ logAppendTimeMs
]

{ #category : 'accessing' }
KafkaProduceResponsePartitionProduce >> logAppendTimeMs: anObject [

	logAppendTimeMs := anObject
]

{ #category : 'accessing' }
KafkaProduceResponsePartitionProduce >> logStartOffset [
	"The log start offset."

	^ logStartOffset
]

{ #category : 'accessing' }
KafkaProduceResponsePartitionProduce >> logStartOffset: anObject [

	logStartOffset := anObject
]

{ #category : 'reading' }
KafkaProduceResponsePartitionProduce >> readFrom: aReader version: version [

	index := aReader int32.
	errorCode := aReader int16.
	baseOffset := aReader int64.
	logAppendTimeMs := aReader int64.
	version >= 5 ifTrue: [ logStartOffset := aReader int64 ].
	version >= 8 ifTrue: [ recordErrors := aReader arrayOf: [ KafkaProduceResponseBatchIndexAndErrorMessage readFrom: aReader version: version ] ].
	version >= 8 ifTrue: [ errorMessage := aReader nullableString ].
	self readTagsFrom: aReader version: version
]

{ #category : 'reading' }
KafkaProduceResponsePartitionProduce >> readTag: tag from: aReader version: version [

	(tag = 0 and: [ version >= 10 ]) ifTrue: [
		currentLeader := KafkaProduceResponseLeaderIdAndEpoch readFrom: aReader version: version.
		^ true ].
	^ false
]

{ #category : 'accessing' }
KafkaProduceResponsePartitionProduce >> recordErrors [
	"The batch indices of records that caused the batch to be dropped."

	^ recordErrors
]

{ #category : 'accessing' }
KafkaProduceResponsePartitionProduce >> recordErrors: anObject [

	recordErrors := anObject
]

{ #category : 'writing' }
KafkaProduceResponsePartitionProduce >> writeOn: aWriter version: version [

	aWriter int32: index.
	aWriter int16: errorCode.
	aWriter int64: baseOffset.
	aWriter int64: logAppendTimeMs.
	version >= 5 ifTrue: [ aWriter int64: logStartOffset ].
	version >= 8 ifTrue: [ aWriter array: recordErrors do: [ :each | each writeOn: aWriter version: version ] ].
	version >= 8 ifTrue: [ aWriter nullableString: errorMessage ].
	self writeTagsOn: aWriter version: version
]

{ #category : 'writing' }
KafkaProduceResponsePartitionProduce >> writeTagsInto: fields version: version [

	version >= 10
		ifTrue: [ currentLeader = KafkaProduceResponseLeaderIdAndEpoch new ifFalse: [ self tag: 0 into: fields with: [ :writer | currentLeader writeOn: writer version: version ] ] ]
		ifFalse: [ currentLeader = KafkaProduceResponseLeaderIdAndEpoch new ifFalse: [ self refuse: 'currentLeader' version: version ] ]
]
