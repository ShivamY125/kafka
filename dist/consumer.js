import { Kafka } from "kafkajs";
const kafka = new Kafka({
    clientId: 'My-App',
    brokers: ['Localhost:9092']
});
const consumer = kafka.consumer({ groupId: 'My-App3' });
// const consumer = kafka.consumer({groupId: 'My-App3' + Math.random()})
const run = async () => {
    await consumer.connect();
    await consumer.subscribe({
        topic: 'payment-done',
        fromBeginning: true
        // It will read all the messages from the beginning og the Topic.
    });
    await consumer.run({
        eachMessage: async ({ topic, message, partition }) => {
            if (!message.value) {
                return;
            }
            console.log({
                partition,
                offset: message.offset,
                value: message?.value?.toString()
            });
        }
    });
};
run().catch(console.error);
