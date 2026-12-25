"
I prove that I know the password, without sending it: SASL SCRAM, RFC 5802. The broker proves that it knows it too.

```
producer settings authentication: (KafkaScramAuthentication sha256User: 'ana' password: 'secret')
```

The password is hashed some thousand times, as often as the broker says. That takes a part of a second, so I keep the result for the next connections.

- hash: the class of the hash function;
- saltedPasswords: from the salt and the count of the broker to the hashed password.
"
Class {
	#name : 'KafkaScramAuthentication',
	#superclass : 'KafkaAuthentication',
	#instVars : [
		'hash',
		'saltedPasswords',
		'guard'
	],
	#category : 'Kafka-Security',
	#package : 'Kafka',
	#tag : 'Security'
}

{ #category : 'accessing' }
KafkaScramAuthentication class >> iterationLimits [
	"What a broker may ask for. Less is not safe, and RFC 7677 sets this limit. More could keep the client busy for minutes."

	^ 4096 to: 1000000
]

{ #category : 'instance creation' }
KafkaScramAuthentication class >> sha256User: aString password: anotherString [

	^ (self user: aString password: anotherString)
		  setHash: SHA256;
		  yourself
]

{ #category : 'instance creation' }
KafkaScramAuthentication class >> sha512User: aString password: anotherString [

	^ (self user: aString password: anotherString)
		  setHash: KafkaSha512;
		  yourself
]

{ #category : 'authenticating' }
KafkaScramAuthentication >> exchangeOver: aKafkaConnection [

	| exchange answer |
	exchange := KafkaScramExchange for: self.
	answer := self send: exchange firstMessage over: aKafkaConnection.
	answer := self send: (exchange finalMessageAfter: answer authBytes utf8Decoded) over: aKafkaConnection.
	exchange verify: answer authBytes utf8Decoded.
	^ answer sessionLifetimeMs
]

{ #category : 'hashing' }
KafkaScramAuthentication >> hash: aByteArray [

	^ hash hashMessage: aByteArray
]

{ #category : 'hashing' }
KafkaScramAuthentication >> hashPasswordWith: salt iterations: count [
	"The function Hi of RFC 5802, which is PBKDF2 for one block."

	| key last result |
	key := password utf8Encoded.
	result := last := self sign: salt , #[ 0 0 0 1 ] with: key.
	count - 1 timesRepeat: [
			last := self sign: last with: key.
			result := result bitXor: last ].
	^ result
]

{ #category : 'initialization' }
KafkaScramAuthentication >> initialize [

	super initialize.
	saltedPasswords := Dictionary new.
	guard := Semaphore forMutualExclusion
]

{ #category : 'accessing' }
KafkaScramAuthentication >> mechanism [

	^ 'SCRAM-SHA-' , (hash hashSize * 8) printString
]

{ #category : 'hashing' }
KafkaScramAuthentication >> saltedPasswordWith: salt iterations: count [

	^ guard critical: [
			  saltedPasswords
				  at: {
						  salt.
						  count }
				  ifAbsentPut: [ self hashPasswordWith: salt iterations: count ] ]
]

{ #category : 'initialization' }
KafkaScramAuthentication >> setHash: aHashFunctionClass [

	hash := aHashFunctionClass
]

{ #category : 'hashing' }
KafkaScramAuthentication >> sign: aByteArray with: key [
	"HMAC."

	^ (HMAC on: hash)
		  key: key;
		  digestMessage: aByteArray
]
