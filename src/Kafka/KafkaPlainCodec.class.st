"
I leave the records as they are.

```
(KafkaCodec named: 'none') pack: #[ 1 2 3 ] ""=> #[1 2 3]""
```
"
Class {
	#name : 'KafkaPlainCodec',
	#superclass : 'KafkaCodec',
	#category : 'Kafka-Records',
	#package : 'Kafka',
	#tag : 'Records'
}

{ #category : 'accessing' }
KafkaPlainCodec class >> codecName [

	^ 'none'
]

{ #category : 'accessing' }
KafkaPlainCodec class >> number [

	^ 0
]

{ #category : 'packing' }
KafkaPlainCodec >> pack: aByteArray [

	^ aByteArray
]

{ #category : 'packing' }
KafkaPlainCodec >> readerOn: aByteArray from: start to: stop maximumSize: anInteger [
	"Nothing is copied, so there is no maximum."

	^ KafkaReader on: aByteArray from: start to: stop
]

{ #category : 'packing' }
KafkaPlainCodec >> unpack: aByteArray from: start to: stop maximumSize: anInteger [

	^ aByteArray copyFrom: start to: stop
]
