"
I pack nothing, as KafkaPlainCodec does, and signal an error when a test wants it. So a test can see what a producer does when the library of a compression is missing.

```
isBroken := true.
codec := KafkaFailingCodec new failWhen: [ isBroken ]
```

I am no KafkaCodec, because every subclass of it can be found by its name.
"
Class {
	#name : 'KafkaFailingCodec',
	#superclass : 'Object',
	#instVars : [
		'condition'
	],
	#category : 'Kafka-Tests-Producer',
	#package : 'Kafka-Tests',
	#tag : 'Producer'
}

{ #category : 'accessing' }
KafkaFailingCodec >> failWhen: aBlock [

	condition := aBlock
]

{ #category : 'accessing' }
KafkaFailingCodec >> number [

	^ 0
]

{ #category : 'packing' }
KafkaFailingCodec >> pack: aByteArray [

	condition value ifTrue: [ self error: 'the library is not there' ].
	^ aByteArray
]
