const express = require('express');
const app = express();
const http = require('http').createServer(app);
const io = require('socket.io')(http);
const Kafka = require('node-rdkafka');
const eventType = require('./eventType');

const producer = new Kafka.Producer({
    'metadata.broker.list': 'localhost:9092'
}, {}, { topic: 'message'});

producer.on('ready', () => {
    console.log("Producer is Ready.");
}).on('error', (err) => {
    console.log("Error in Producer", err);
})

producer.connect();

const consumer = new Kafka.KafkaConsumer({
    'group.id': 'test-group',
    'metadata.broker.list': 'localhost:9092'
}, {});

consumer.on('ready', () => {
    console.log("Consumer is Ready.");
    consumer.subscribe(['message']);
    consumer.consume();
}).on('data', (data) => {
    const decodedMessage = eventType.fromBuffer(data.value);
    io.emit('message_received', decodedMessage);
}).on('error', (err) => {
    console.log("Error in Consumer", err);
})

consumer.connect();

app.use(express.static('public'));

io.on('connection', (socket) => {
    console.log("A user has connected.");

    socket.on('new_message', (msg) => {
        const encodedMessage = eventType.toBuffer(msg);
        producer.produce('message', null, encodedMessage);
    })
})

http.listen(3000, () => {
    console.log("Server is running in http://localhost:3000");
})



