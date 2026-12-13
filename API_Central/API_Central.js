const express = require("express");
const {Kafka, logLevel} = require("kafkajs"); 

const port = process.env.PORT || 3000;
const KAFKA_ADDR = process.env.KAFKA_ADDR || "localhost:9092";

// crear la aplicación y la conexion a kafka
const appSD = express();
appSD.set("trust proxy", true);   // detrás del proxy de Railway: request.ip es la IP real del cliente (cabecera X-Forwarded-For)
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
const errorClimaAvisado = {};     // ws_id -> último error de OpenWeather ya comunicado a WM_Central (para avisar solo cuando cambia)
const enviandoErrorClima = new Set();   // ws_id con un aviso en camino (evita avisos repetidos mientras Kafka tarda)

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

// avisa a WM_Central de que no hay clima (error de OpenWeather) o de que ya se ha recuperado.
// Solo se envía cuando cambia la situación; si Kafka falla, se reintenta en la siguiente actualización de WM_W.
function avisarErrorClima(ws_id, datos, ip) {
  const error = datos.error || null;
  const avisado = errorClimaAvisado[ws_id] || null;
  if (error === avisado || enviandoErrorClima.has(ws_id)) {
    return;
  }
  enviandoErrorClima.add(ws_id);
  const mensaje = error
    ? { tipo: "ERROR_CLIMA", ws_id, ciudad: datos.ciudad, error, ip }
    : { tipo: "CLIMA_OK", ws_id, ciudad: datos.ciudad, ip };
  enviarACentral(mensaje).then((enviado) => {
    if (enviado) {
      errorClimaAvisado[ws_id] = error;
      const texto = error ? `[ERROR CLIMA] ${ws_id}: ${error}` : `[CLIMA RESTABLECIDO] ${ws_id}`;
      mensajesClima.push(texto);
      console.log(texto);
    }
  }).finally(() => enviandoErrorClima.delete(ws_id));
}

appSD.put("/weather/:ws_id", (request, response) => {
  const { ws_id } = request.params;
  if (!request.body.ciudad) {
    return response.status(400).json({ error: "Falta la ciudad" });
  }
  clima[ws_id] = request.body;
  avisarErrorClima(ws_id, request.body, request.ip);
  response.json(clima[ws_id]);
});

appSD.get("/weather", (request, response) => {
  response.json(clima);
});

appSD.listen(port, () => {
  console.log(`API_Central escuchando en el puerto ${port}`);
});

escucharCentral();
