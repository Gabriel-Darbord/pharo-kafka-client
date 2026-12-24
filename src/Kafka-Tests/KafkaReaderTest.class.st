"
I test KafkaReader and KafkaWriter: what one writes, the other reads, and damaged bytes give an error that says what is wrong.
"
Class {
	#name : 'KafkaReaderTest',
	#superclass : 'TestCase',
	#category : 'Kafka-Tests-Protocol',
	#package : 'Kafka-Tests',
	#tag : 'Protocol'
}

{ #category : 'helpers' }
KafkaReaderTest >> assertDamaged: aByteArray with: aSelector says: aString [

	self assertDamagedReader: (KafkaReader on: aByteArray) do: [ :reader | reader perform: aSelector ] says: aString
]

{ #category : 'helpers' }
KafkaReaderTest >> assertDamagedReader: aReader do: aBlock says: aString [

	self
		should: [ aBlock value: aReader ]
		raise: KafkaDamagedData
		whoseDescriptionIncludes: aString
		description: 'The error says what is wrong'
]

{ #category : 'helpers' }
KafkaReaderTest >> assertValues: values writtenWith: writeSelector areReadWith: readSelector [

	values do: [ :each |
			#( false true ) do: [ :flexible |
					| writer reader |
					writer := KafkaWriter new.
					writer flexible: flexible.
					writer perform: writeSelector with: each.
					reader := KafkaReader on: writer contents.
					reader flexible: flexible.
					self assert: (reader perform: readSelector) equals: each.
					self assert: reader atEnd ] ]
]

{ #category : 'tests' }
KafkaReaderTest >> testBytesAreThoseOfTheProtocol [

	| writer |
	writer := KafkaWriter new.
	writer
		int16: 258;
		string: 'ab';
		unsignedVarint: 300;
		varint: -2.
	self assert: writer contents equals: #[ 1 2 0 2 97 98 172 2 3 ].
	writer
		reset;
		flexible: true;
		string: 'ab';
		nullableString: nil.
	self assert: writer contents equals: #[ 3 97 98 0 ]
]

{ #category : 'tests' }
KafkaReaderTest >> testDataThatEndsTooEarlyIsAnError [

	self assertDamaged: #[ 0 0 1 ] with: #int32 says: '4 bytes are needed, and only 3 are left'.
	self assertDamaged: #[ 0 5 97 98 ] with: #string says: '5 bytes are needed, and only 2 are left'.
	self assertDamaged: #[ 128 128 ] with: #unsignedVarint says: 'ends too early'
]

{ #category : 'tests' }
KafkaReaderTest >> testHugeLengthsAreErrorsBeforeAnythingIsMade [

	| huge |
	huge := #[ 127 255 255 255 0 0 ].
	self assertDamaged: huge with: #bytesValue says: '2147483647 bytes are needed, and only 2 are left'.
	self
		assertDamagedReader: (KafkaReader on: huge)
		do: [ :reader | reader arrayOf: [ self fail: 'No element may be read' ] ]
		says: '2147483647 bytes are needed'.
	self assertDamaged: #[ 255 255 255 254 0 0 ] with: #bytesValue says: 'negative: -2'
]

{ #category : 'tests' }
KafkaReaderTest >> testNilIsAnErrorWhereItMayNotBe [

	self assertDamaged: #[ 255 255 ] with: #string says: 'string is nil'.
	self assertDamaged: #[ 255 255 255 255 ] with: #bytesValue says: 'value of bytes is nil'.
	self should: [ KafkaWriter new string: nil ] raise: KafkaUnwritableValue.
	self should: [ KafkaWriter new bytesValue: nil ] raise: KafkaUnwritableValue.
	self should: [ KafkaWriter new array: nil do: [ :each |  ] ] raise: KafkaUnwritableValue
]

{ #category : 'tests' }
KafkaReaderTest >> testNumbersAreReadAsWritten [

	self assertValues: #( 0 1 -1 127 -128 ) writtenWith: #int8: areReadWith: #int8.
	self assertValues: #( 0 255 ) writtenWith: #uint8: areReadWith: #uint8.
	self assertValues: #( 0 1 -1 32767 -32768 ) writtenWith: #int16: areReadWith: #int16.
	self assertValues: #( 0 65535 ) writtenWith: #uint16: areReadWith: #uint16.
	self assertValues: #( 0 1 -1 2147483647 -2147483648 ) writtenWith: #int32: areReadWith: #int32.
	self assertValues: #( 0 4294967295 ) writtenWith: #uint32: areReadWith: #uint32.
	self
		assertValues: #( 0 1 -1 9223372036854775807 -9223372036854775808 4294967296 -4294967297 )
		writtenWith: #int64:
		areReadWith: #int64.
	self assertValues: #( 0.0 1.5 -2.25e100 ) writtenWith: #float64: areReadWith: #float64.
	self assertValues: #( true false ) writtenWith: #boolean: areReadWith: #boolean
]

{ #category : 'tests' }
KafkaReaderTest >> testNumbersOfVariableSizeAreReadAsWritten [

	self assertValues: #( 0 1 127 128 16383 16384 4294967295 ) writtenWith: #unsignedVarint: areReadWith: #unsignedVarint.
	self assertValues: #( 0 1 -1 63 -64 64 -65 2147483647 -2147483648 ) writtenWith: #varint: areReadWith: #varint.
	self assertValues: #( 0 -1 9223372036854775807 -9223372036854775808 ) writtenWith: #varint: areReadWith: #varlong
]

{ #category : 'tests' }
KafkaReaderTest >> testNumbersOutOfRangeAreNotWritten [

	{
		(#int8: -> 128).
		(#uint8: -> -1).
		(#int16: -> 32768).
		(#uint16: -> 65536).
		(#int32: -> 2147483648).
		(#uint32: -> -1).
		(#int64: -> (2 ** 63)).
		(#unsignedVarint: -> -1) } do: [ :each |
		self should: [ KafkaWriter new perform: each key with: each value ] raise: KafkaUnwritableValue ]
]

{ #category : 'tests' }
KafkaReaderTest >> testStringThatIsNotUtf8IsAnError [

	self assertDamaged: #[ 0 2 255 255 ] with: #string says: 'not in UTF-8'
]

{ #category : 'tests' }
KafkaReaderTest >> testStringsAndBytesAreReadAsWritten [

	| strings bytes |
	strings := {
		           ''.
		           'abc'.
		           ('é世' , (Character codePoint: 16r1F600) asString).
		           (String new: 300 withAll: $x) }.
	self assertValues: strings writtenWith: #string: areReadWith: #string.
	self assertValues: (strings copyWith: nil) writtenWith: #nullableString: areReadWith: #nullableString.
	self assertValues: (strings copyWith: nil) writtenWith: #shortNullableString: areReadWith: #shortNullableString.
	bytes := {
		         #[  ].
		         #[ 1 2 255 ].
		         (ByteArray new: 300 withAll: 7) }.
	self assertValues: bytes writtenWith: #bytesValue: areReadWith: #bytesValue.
	self assertValues: (bytes copyWith: nil) writtenWith: #nullableBytesValue: areReadWith: #nullableBytesValue.
	self
		assertValues: {
				UUID nilUUID.
				UUID new }
		writtenWith: #uuid:
		areReadWith: #uuid
]

{ #category : 'tests' }
KafkaReaderTest >> testTooLongVariableNumbersAreErrors [

	self assertDamaged: (ByteArray new: 12 withAll: 255) with: #unsignedVarint says: 'more than 5 bytes'.
	self assertDamaged: (ByteArray new: 12 withAll: 255) with: #unsignedVarlong says: 'more than 10 bytes'.
	self assertDamaged: #[ 255 255 255 255 127 ] with: #unsignedVarint says: 'more than 32 bits'
]

{ #category : 'tests' }
KafkaReaderTest >> testWriterGrowsAtEachPlace [
	"More room is made in the middle of each kind of value."

	1 to: 300 do: [ :size |
			| writer |
			writer := KafkaWriter new.
			writer putBytes: (ByteArray new: size).
			writer
				unsignedVarint: 300;
				int8: 1;
				uint8: 2;
				int16: 3;
				int32: 4;
				int64: 5.
			self assert: (writer contents allButFirst: size) equals: #[ 172 2 1 2 0 3 0 0 0 4 0 0 0 0 0 0 0 5 ] ]
]
