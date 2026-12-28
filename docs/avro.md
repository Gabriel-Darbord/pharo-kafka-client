# Records in Avro

A topic holds bytes. Many teams write these bytes in [Apache Avro](https://avro.apache.org),
because it is compact and has a schema. The schemas are often in a *schema registry*, a
server that all the programs know. Each record then has only the number of its schema.

[pharo-avro](https://github.com/Gabriel-Darbord/pharo-avro) makes and reads these bytes, and
asks the registry. It is a project of its own, and this one does not load it. Load its group
`Registry` too:

```smalltalk
Metacello new
	baseline: 'Avro';
	repository: 'github://Gabriel-Darbord/pharo-avro:main/src';
	load: 'Registry'.
```

## Write

A producer has two blocks that turn your objects into bytes, `keyEncoder:` and
`valueEncoder:`. Let the registry make the bytes:

```smalltalk
registry := AvroSchemaRegistry on: 'http://localhost:8081'.
subject := registry subject: 'avro-orders-value'.
schema := AvroSchema fromString: '{"type":"record","name":"Order","fields":[
	{"name":"item","type":"string"},
	{"name":"price","type":"int"}]}'.

administration := KafkaAdministration on: 'localhost:9092'.
administration createTopic: 'avro-orders' partitions: 1.

producer := KafkaProducer on: 'localhost:9092'.
producer valueEncoder: [ :order | order ifNotNil: [ subject encode: order as: schema ] ].
producer send: { 'item' -> 'book'. 'price' -> 7 } asDictionary to: 'avro-orders' key: 'ana'.
producer flush.
```

A registry keeps the versions of a schema under a name, the *subject*. By custom, it is the
name of the topic with `-value` or `-key`. The first record registers the schema there. After
that, the registry is not asked again.

The blocks also get `nil`. In a topic that keeps only the last record of each key, `nil` means
that the key was deleted. So it has to stay `nil`, and `ifNotNil:` does that.

## Read

A consumer has `keyDecoder:` and `valueDecoder:`, which get the bytes. Each record says which
schema it has, and the registry client asks for it once:

```smalltalk
consumer := KafkaConsumer on: 'localhost:9092' topics: #( 'avro-orders' ).
consumer valueDecoder: [ :bytes | bytes ifNotNil: [ registry decode: bytes ] ].
order := consumer upToEnd first value. "=> Order(item: 'book' price: 7)"
order at: 'price'. "=> 7"
```

The reader needs no schema, and does not have to know the writer. The Java client and
Confluent's clients for other languages write and read the same bytes.

## When the schema changes

Another program adds a field. The registry accepts it as a second version, because the field
has a default value:

```smalltalk
newer := AvroSchema fromString: '{"type":"record","name":"Order","fields":[
	{"name":"item","type":"string"},
	{"name":"price","type":"int"},
	{"name":"currency","type":"string","default":"EUR"}]}'.
producer valueEncoder: [ :each | each ifNotNil: [ subject encode: each as: newer ] ].
producer
	send: { 'item' -> 'pen'. 'price' -> 2. 'currency' -> 'USD' } asDictionary
	to: 'avro-orders'
	key: 'bob'.
producer flush.
subject versions. "=> #(1 2)"
```

The topic now has records of both versions. With `decode:as:` a reader gets them all in the
form of its own schema:

```smalltalk
reader := KafkaConsumer on: 'localhost:9092' topics: #( 'avro-orders' ).
reader valueDecoder: [ :bytes | bytes ifNotNil: [ registry decode: bytes as: newer ] ].
(reader upToEnd collect: [ :each | each value at: 'currency' ]) asArray. "=> #('EUR' 'USD')"
```

## Your own classes

An `AvroMapper` says which class a record becomes. Here the class is `Association`, which
every image has:

```smalltalk
mapper := AvroMapper on: schema.
(mapper mapClass: Association to: 'Order')
	at: 'item' get: #key set: #key:;
	at: 'price' get: #value set: #value:.

producer valueEncoder: [ :each | each ifNotNil: [ subject encode: each mapper: mapper ] ].
producer send: 'lamp' -> 30 to: 'avro-orders' key: 'eve'.
producer flush.

objects := KafkaConsumer on: 'localhost:9092' topics: #( 'avro-orders' ).
objects valueDecoder: [ :bytes | bytes ifNotNil: [ registry decode: bytes mapper: mapper ] ].
(objects upToEnd collect: [ :each | each value ]) asArray. "=> {'book'->7. 'pen'->2. 'lamp'->30}"
```

## When something is wrong

When the registry is down, the block signals an `AvroRegistryUnavailableError`:

- In a producer, `send:to:key:` signals it, and nothing is sent.
- In a consumer, the message that reads signals it. The consumer does not pass the record, and
  gives it again the next time.

[Schema registries](https://github.com/Gabriel-Darbord/pharo-avro/blob/main/docs/registry.md)
in pharo-avro has the rest: passwords, TLS, references between schemas, and programs that must
not register a schema.

## Without a registry

An `AvroSchemaStore` keeps the schemas in the image, each under a number that you choose. Both
sides must have the same numbers:

```smalltalk
store := AvroSchemaStore new.
store at: 1 put: schema.
store decode: (schema encodeFramed: { 'item' -> 'book'. 'price' -> 7 } asDictionary id: 1). "=> Order(item: 'book' price: 7)"
```

```smalltalk
{ consumer. reader. objects. producer } do: [ :each | each close ].
administration deleteTopic: 'avro-orders'; close.
```
