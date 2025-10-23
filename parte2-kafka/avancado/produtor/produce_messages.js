const kafka = require("kafka-node");

const cluster1Brokers = ["localhost:9092", "localhost:9093", "localhost:9094"];
const cluster2Brokers = ["localhost:39092", "localhost:39093", "localhost:39094"];

const topicsCluster1 = Array.from({ length: 5 }, (_, i) => `cluster1_teste_${i + 1}`);
const topicsCluster2 = Array.from({ length: 5 }, (_, i) => `cluster2_teste_${i + 1}`);

const messagesPerSecond = 5000;
const runTimeSeconds = 20;

const client1 = new kafka.KafkaClient({ kafkaHost: cluster1Brokers.join(",") });
const producer1 = new kafka.Producer(client1);
const client2 = new kafka.KafkaClient({ kafkaHost: cluster2Brokers.join(",") });
const producer2 = new kafka.Producer(client2);

client1.setMaxListeners(50);
client2.setMaxListeners(50);

let ready1 = false;
let ready2 = false;
let started = false;

function tryStart() {
  if (started) return;
  if (ready1 && ready2) {
    started = true;
    startProducing();
  }
}

// timeout de segurança — evita travar se um cluster estiver offline
setTimeout(() => {
  if (!started) {
    console.warn("Timeout de conexão — iniciando mesmo assim.");
    started = true;
    startProducing();
  }
}, 10000);

producer1.on("ready", () => {
  ready1 = true;
  console.log("Producer conectado ao Cluster 1");
  tryStart();
});
producer2.on("ready", () => {
  ready2 = true;
  console.log("Producer conectado ao Cluster 2");
  tryStart();
});

producer1.on("error", (err) => console.error("Erro no Producer Cluster1:", err.message));
producer2.on("error", (err) => console.error("Erro no Producer Cluster2:", err.message));

function startProducing() {
  console.log("Iniciando produção de mensagens...");
  const start = Date.now();
  let count = 0;

  const sendMessages = () => {
    if ((Date.now() - start) / 1000 > runTimeSeconds) {
      console.log(`Finalizado — enviadas ${count} mensagens.`);
      producer1.close();
      producer2.close();
      return;
    }

    for (let i = 0; i < messagesPerSecond; i++) {
      const cluster = Math.random() > 0.5 ? "cluster1" : "cluster2";
      const topic =
        cluster === "cluster1"
          ? topicsCluster1[Math.floor(Math.random() * topicsCluster1.length)]
          : topicsCluster2[Math.floor(Math.random() * topicsCluster2.length)];

      const message = JSON.stringify({
        id: Math.floor(Math.random() * 1e9),
        timestamp: new Date().toISOString(),
        cluster,
      });

      const payload = [{ topic, messages: message }];

      if (cluster === "cluster1" && ready1) {
        producer1.send(payload, (err) => {
          if (err) console.error("Erro cluster1:", err.message);
        });
      } else if (cluster === "cluster2" && ready2) {
        producer2.send(payload, (err) => {
          if (err) console.error("Erro cluster2:", err.message);
        });
      }

      count++;
    }

    setTimeout(sendMessages, 1000);
  };

  sendMessages();
}
