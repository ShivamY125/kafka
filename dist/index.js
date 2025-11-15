import { Kafka } from "kafkajs";
const kafka = new Kafka({
    clientId: 'My-App',
    brokers: ["localhost:9092"]
});
const producer = kafka.producer();
const consumer = kafka.consumer({ groupId: "My-App-3" });
const run = async () => {
    await producer.connect();
    await producer.send({
        topic: "quickstart-events",
        messages: [{
                value: "Hello kafka JS user from Nodejs Process."
            }]
    });
    // Producer
    await consumer.connect();
    await consumer.subscribe({
        topic: "quickstart-events",
        fromBeginning: true
        // from Beginning true will give all the event from beginenning.
    });
    // COnsumer
    await consumer.run({
        eachMessage: async ({ topic, partition, message }) => {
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
