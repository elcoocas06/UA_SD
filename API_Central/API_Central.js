const express = require("express");
const {Kafka, logLevel} = require("kafkajs"); 

const port = process.env.PORT || 3000;
const KAFKA_ADDR = process.env.KAFKA_ADDR || "localhost:9092";

// crear la aplicación y la conexion a kafka
const appSD = express();
appSD.use(express.json());

const kafka = new Kafka({
  clientId: "api_central",
  brokers: [KAFKA_ADDR],
  connectionTimeout: 3000,
  retry: {retries: 1},
  logLevel: logLevel.NOTHING,
});

let estadoCentral = null; //guarda el último estado que ha enviado Central:
let horaEstado = 0;       //guarda cuándo llegó ese estado, para saber si Central sigue viva.
const clima = {};
const mensajesClima = [];

// enviar alertas a central
const producer = kafka.producer();
let productorConectado = false;

async function enviarACentral(mensaje) {
  try {
    if (!productorConectado) {
      await producer.connect();
      productorConectado = true;
    }
    await producer.send({topic: "wm_weather", messages: [{value: JSON.stringify(mensaje)}]});
    return true;
  } catch (error) {
    console.log("[ERROR] No se puede enviar el aviso a WM_Central: Kafka no disponible");
    productorConectado = false;
    return false;
  }
}

// recibir estado de central
async function escucharCentral() {
  const consumer = kafka.consumer({
    groupId: "api-central-" + Date.now()
  })

  try {
    await consumer.connect();
    await consumer.subscribe({topic: "wm_central_state", fromBeginning: false});
    console.log("[KAFKA] Escuchando el estado de WM_Central");
    await consumer.run({
      eachMessage: async ({message}) => {
        estadoCentral = JSON.parse(message.value.toString());
        horaEstado = Date.now();
      },
    });
  } catch (error) {
    console.log("[ERROR] Kafka no disponible. Reintento en 3s");
    setTimeout(escucharCentral, 3000);
  }
}

// saber si central esta viva
function centralDisponible() {
  return estadoCentral !== null && Date.now() - horaEstado < 5000;
}

// consultas del front

appSD.get("/estaciones", (request, response) => {
  if (!centralDisponible()) {
    return response.status(503).json({error: "WM_Central no disponible"});
  }
  response.json(estadoCentral.estaciones);
});

appSD.get("/operarios", (request, response) => {
  if (!centralDisponible()) {
    return response.status(503).json({error: "WM_Central no disponible"});
  }
  response.json(estadoCentral.operarios);
});

appSD.get("/riegos", (request, response) => {
  if (!centralDisponible()) {
    return response.status(503).json({error: "WM_Central no disponible"});
  }
  const enCurso = estadoCentral.estaciones.filter((ws) => ws.estado === "REGANDO");
  response.json(enCurso);
});

appSD.get("/mensajes", (request, response) => {
  response.json({
    central: centralDisponible() ? estadoCentral.mensajes : ["WM_Central no disponible"],
    clima: mensajesClima,
  });
});

// rutas que usa WM_W
appSD.post("/alerts", async (request, response) => {
  const { ws_id, motivo, temp, ciudad } = request.body;
  if (!ws_id || !motivo) {
    return response.status(400).json({ error: "Faltan ws_id o motivo" });
  }
  const enviado = await enviarACentral({ tipo: "ALERTA", ws_id, motivo, temp, ciudad, ip: request.ip });
  if (!enviado) {
    return response.status(503).json({ error: "WM_Central no disponible" });
  }
  mensajesClima.push(`[ALERTA] ${ws_id}: ${motivo} (${temp} C en ${ciudad})`);
  console.log(`[ALERTA] ${ws_id}: ${motivo} (${temp} C en ${ciudad})`);
  response.status(202).json({ ws_id, motivo });
});

appSD.delete("/alerts/:ws_id", async (request, response) => {
  const { ws_id } = request.params;
  const enviado = await enviarACentral({ tipo: "FIN", ws_id, ip: request.ip });
  if (!enviado) {
    return response.status(503).json({ error: "WM_Central no disponible" });
  }
  mensajesClima.push(`[ALERTA CANCELADA] ${ws_id}`);
  console.log(`[ALERTA CANCELADA] ${ws_id}`);
  response.status(202).end();
});

appSD.put("/weather/:ws_id", (request, response) => {
  const { ws_id } = request.params;
  if (!request.body.ciudad) {
    return response.status(400).json({ error: "Falta la ciudad" });
  }
  clima[ws_id] = request.body;
  response.json(clima[ws_id]);
});

appSD.get("/weather", (request, response) => {
  response.json(clima);
});

appSD.listen(port, () => {
  console.log(`API_Central escuchando en el puerto ${port}`);
});

escucharCentral();