"
I pack the records with LZ4, in pure Pharo, through https://github.com/svenvc/pharo-lz4-tools.

```
(KafkaCodec named: 'lz4') pack: #[ 1 1 1 1 1 1 1 1 ]
```
"
Class {
	#name : 'KafkaLZ4Codec',
	#superclass : 'KafkaCodec',
	#category : 'Kafka-LZ4',
	#package : 'Kafka-LZ4'
}

{ #category : 'accessing' }
KafkaLZ4Codec class >> codecName [

	^ 'lz4'
]

{ #category : 'accessing' }
KafkaLZ4Codec class >> number [

	^ 3
]

{ #category : 'packing' }
KafkaLZ4Codec >> pack: aByteArray [

	^ KafkaLZ4Compressor new compress: aByteArray
]

{ #category : 'packing' }
KafkaLZ4Codec >> unpack: aByteArray from: start to: stop maximumSize: anInteger [

	| unpacked |
	unpacked := KafkaUnpackedBytes atMost: anInteger.
	LZ4Decompressor new decompressFrom: (ReadStream on: aByteArray from: start to: stop) to: unpacked.
	^ unpacked contents
]
