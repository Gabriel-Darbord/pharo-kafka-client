"
I am the part BatchIndexAndErrorMessage of KafkaProduceResponse. Its comment has an example.

KafkaCodeGenerator wrote me from protocol/messages/ProduceResponse.json. Do not change me by hand.
"
Class {
	#name : 'KafkaProduceResponseBatchIndexAndErrorMessage',
	#superclass : 'KafkaStruct',
	#instVars : [
		'batchIndex',
		'batchIndexErrorMessage'
	],
	#category : 'Kafka-Messages-Produce',
	#package : 'Kafka-Messages',
	#tag : 'Produce'
}

{ #category : 'accessing' }
KafkaProduceResponseBatchIndexAndErrorMessage >> batchIndex [
	"The batch index of the record that caused the batch to be dropped."

	^ batchIndex
]

{ #category : 'accessing' }
KafkaProduceResponseBatchIndexAndErrorMessage >> batchIndex: anObject [

	batchIndex := anObject
]

{ #category : 'accessing' }
KafkaProduceResponseBatchIndexAndErrorMessage >> batchIndexErrorMessage [
	"The error message of the record that caused the batch to be dropped."

	^ batchIndexErrorMessage
]

{ #category : 'accessing' }
KafkaProduceResponseBatchIndexAndErrorMessage >> batchIndexErrorMessage: anObject [

	batchIndexErrorMessage := anObject
]

{ #category : 'initialization' }
KafkaProduceResponseBatchIndexAndErrorMessage >> initialize [

	super initialize.
	batchIndex := 0
]

{ #category : 'reading' }
KafkaProduceResponseBatchIndexAndErrorMessage >> readFrom: aReader version: version [

	batchIndex := aReader int32.
	batchIndexErrorMessage := aReader nullableString.
	self readTagsFrom: aReader version: version
]

{ #category : 'writing' }
KafkaProduceResponseBatchIndexAndErrorMessage >> writeOn: aWriter version: version [

	aWriter int32: batchIndex.
	aWriter nullableString: batchIndexErrorMessage.
	self writeTagsOn: aWriter version: version
]
