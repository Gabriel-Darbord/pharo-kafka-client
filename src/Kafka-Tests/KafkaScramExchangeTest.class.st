"
I check SCRAM with the example of RFC 7677, and with brokers that answer something wrong.
"
Class {
	#name : 'KafkaScramExchangeTest',
	#superclass : 'TestCase',
	#category : 'Kafka-Tests-Security',
	#package : 'Kafka-Tests',
	#tag : 'Security'
}

{ #category : 'private' }
KafkaScramExchangeTest >> assert: aString isRefusedWith: anotherString [
	"The string is the first answer of the broker."

	self
		should: [ self exchange finalMessageAfter: aString ]
		raise: KafkaError
		whoseDescriptionIncludes: anotherString
		description: 'It says what is wrong'
]

{ #category : 'private' }
KafkaScramExchangeTest >> exchange [
	"With the user, the password and the random text of RFC 7677."

	^ KafkaScramExchange for: (KafkaScramAuthentication sha256User: 'user' password: 'pencil') nonce: 'rOprNGfwEbeRWgbNEkqO'
]

{ #category : 'private' }
KafkaScramExchangeTest >> serverFirst [

	^ 'r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096'
]

{ #category : 'tests' }
KafkaScramExchangeTest >> testBrokerThatDoesNotKnowThePassword [

	| exchange |
	exchange := self exchange.
	exchange finalMessageAfter: self serverFirst.
	self should: [ exchange verify: 'v=AAAA' ] raise: KafkaError.
	self should: [ exchange verify: '' ] raise: KafkaError.
	self
		should: [ exchange verify: 'e=other-error' ]
		raise: KafkaError
		whoseDescriptionIncludes: 'other-error'
		description: 'What the broker says is told'
]

{ #category : 'tests' }
KafkaScramExchangeTest >> testBrokerWithAnotherNonce [
	"Somebody who sends an old answer again cannot know my random text."

	self assert: 'r=another,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096' isRefusedWith: 'did not repeat'.
	self assert: 'r=rOprNGfwEbeRWgbNEkqO,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096' isRefusedWith: 'did not repeat'
]

{ #category : 'tests' }
KafkaScramExchangeTest >> testBrokerWithoutSalt [

	self assert: 'r=rOprNGfwEbeRWgbNEkqOx,i=4096' isRefusedWith: 'no salt'.
	self assert: '' isRefusedWith: 'did not repeat'
]

{ #category : 'tests' }
KafkaScramExchangeTest >> testExampleOfTheStandard [

	| exchange |
	exchange := self exchange.
	self assert: exchange firstMessage equals: 'n,,n=user,r=rOprNGfwEbeRWgbNEkqO'.
	self
		assert: (exchange finalMessageAfter: self serverFirst)
		equals: 'c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ='.
	exchange verify: 'v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4='
]

{ #category : 'tests' }
KafkaScramExchangeTest >> testNameWithSigns [
	"A comma and an equals sign have a meaning in the messages."

	self
		assert: (KafkaScramExchange for: (KafkaScramAuthentication sha256User: 'a=b,c' password: '') nonce: 'x') firstMessage
		equals: 'n,,n=a=3Db=2Cc,r=x'
]

{ #category : 'tests' }
KafkaScramExchangeTest >> testNonceIsNew [

	self deny: KafkaScramExchange newNonce equals: KafkaScramExchange newNonce
]

{ #category : 'tests' }
KafkaScramExchangeTest >> testTooFewOrTooManyRounds [
	"Few rounds make the password easy to guess, and a very large number keeps the client busy."

	#( '1' '4095' '2000000000' '-5' 'many' ) do: [ :each |
		self assert: 'r=rOprNGfwEbeRWgbNEkqOx,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=' , each isRefusedWith: 'to be hashed' ]
]
