# Records in Avro

A topic holds bytes. Many teams write these bytes in [Apache Avro](https://avro.apache.org),
because it is compact and has a schema. [pharo-avro](https://github.com/Gabriel-Darbord/pharo-avro)
makes and reads them. It is a project of its own, and this one does not load it.

A producer and a consumer have two blocks each, one for keys and one for values. They turn
your objects into bytes, and the bytes into objects:

```smalltalk
schema := AvroSchema fromString: '{"type":"record","name":"Order","fields":[
	{"name":"item","type":"string"},
	{"name":"price","type":"int"}]}'.

administration := KafkaAdministration on: 'localhost:9092'.
administration createTopic: 'avro-orders' partitions: 1.

producer := KafkaProducer on: 'localhost:9092'.
producer valueEncoder: [ :order | schema encodeFramed: order id: 1 ].
producer send: { 'item' -> 'book'. 'price' -> 7 } asDictionary to: 'avro-orders' key: 'ana'.
producer flush.
```

The encoder writes a *frame*: a zero, the number of the schema, then the value. The clients
that use a schema registry write the same frame. The reader finds the schema by its number:

```smalltalk
store := AvroSchemaStore new.
store at: 1 put: schema.

consumer := KafkaConsumer on: 'localhost:9092' topics: #( 'avro-orders' ).
consumer valueDecoder: [ :bytes | store decode: bytes ].
order := consumer upToEnd first value. "=> Order(item: 'book' price: 7)"
order at: 'price'. "=> 7"
```

A value that is `nil` is not given to the blocks: it stays `nil`. In a topic that keeps only
the last record of each key, it means that the key was deleted.

There is no schema registry here. To ask one for a schema that the store does not have, see
[Messages](https://github.com/Gabriel-Darbord/pharo-avro/blob/main/docs/messages.md) in
pharo-avro.

```smalltalk
consumer close.
producer close.
administration deleteTopic: 'avro-orders'; close.
```
