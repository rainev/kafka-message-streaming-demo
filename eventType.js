const avro = require('avsc');

const eventType = avro.Type.forSchema({
    type: 'record',
    fields: [
        { name: 'title', type: 'string' },
        { name: 'body', type: 'string' }
    ]
});

module.exports = eventType;