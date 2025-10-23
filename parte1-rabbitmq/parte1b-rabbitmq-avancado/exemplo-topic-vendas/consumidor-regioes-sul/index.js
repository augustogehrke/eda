const amqp = require('amqplib');

const RABBITMQ_URL = 'amqp://admin:admin@localhost:5672';
const EXCHANGE_NAME = 'vendas_topic_exchange';
const BINDING_PATTERN = 'venda.*.sul'; // Vendas de todas as regiões SUL

async function startConsumer() {
  const connection = await amqp.connect(RABBITMQ_URL);
  const channel = await connection.createChannel();

  await channel.assertExchange(EXCHANGE_NAME, 'topic', { durable: false });
  
  const q = await channel.assertQueue('', { exclusive: true });
  console.log(`[*] Consumidor REGIÕES SUL esperando na fila: ${q.queue}`);

  // A MÁGICA ESTÁ AQUI: Ligando com o padrão '*'
  channel.bindQueue(q.queue, EXCHANGE_NAME, BINDING_PATTERN);
  console.log(`--> Inscrito com o padrão: "${BINDING_PATTERN}"`);

  channel.consume(q.queue, (msg) => {
    console.log(`[🗺️ Dashboard Regiões Sul] Recebido [${msg.fields.routingKey}]: ${msg.content.toString()}`);
  }, { noAck: true });
}

startConsumer().catch(console.error);