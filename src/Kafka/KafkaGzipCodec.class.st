"
I pack the records with gzip, through the streams that every Pharo image has.

```
(KafkaCodec named: 'gzip') pack: #[ 1 1 1 1 1 1 1 1 ]
```
"
Class {
	#name : 'KafkaGzipCodec',
	#superclass : 'KafkaCodec',
	#category : 'Kafka-Records',
	#package : 'Kafka',
	#tag : 'Records'
}

{ #category : 'accessing' }
KafkaGzipCodec class >> codecName [

	^ 'gzip'
]

{ #category : 'accessing' }
KafkaGzipCodec class >> number [

	^ 1
]

{ #category : 'packing' }
KafkaGzipCodec >> pack: aByteArray [

	^ ByteArray streamContents: [ :stream |
			  (GZipWriteStream on: stream)
				  nextPutAll: aByteArray;
				  close ]
]

{ #category : 'packing' }
KafkaGzipCodec >> unpack: aByteArray from: start to: stop maximumSize: anInteger [
	"One piece after the other, so that a small packet cannot take all the memory."

	| source buffer unpacked count |
	source := GZipReadStream on: aByteArray from: start to: stop.
	buffer := ByteArray new: (stop - start + 1 * 4 max: 4096).
	unpacked := KafkaUnpackedBytes atMost: anInteger.
	[ (count := source readInto: buffer startingAt: 1 count: buffer size) > 0 ] whileTrue: [
		unpacked next: count putAll: buffer startingAt: 1 ].
	^ unpacked contents
]
