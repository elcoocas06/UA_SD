// Colores de cada estado (clases del <style> de index.html)
const COLORES = { "DISPONIBLE": "verde", "REGANDO": "verde", "FUGA": "rojo",
                  "FUERA DE SERVICIO": "naranja", "DESCONECTADA": "gris",
                  "Mensajes no comprensibles": "rojo", "Claves revocadas": "naranja" };

// Pide un recurso a API_Central (a través del servidor del Front)
async function pedir(recurso) {
  const respuesta = await fetch("/api/" + recurso);
  const datos = await respuesta.json();
  if (!respuesta.ok) {
    throw new Error(datos.error);
  }
  return datos;
}

// Rellena el cuerpo de una tabla. filas = [[celda, celda, ...], ...]
function rellenar(id, filas) {
  const tabla = document.getElementById(id);
  tabla.innerHTML = "";
  for (const celdas of filas) {
    const tr = document.createElement("tr");
    for (const texto of celdas) {
      const td = document.createElement("td");
      td.textContent = texto;
      td.className = COLORES[texto] || "";
      tr.appendChild(td);
    }
    tabla.appendChild(tr);
  }
}

function textoClima(c) {
  if (!c) return "-";
  if (c.error) return c.error;
  return `${c.ciudad}: ${Number(c.temp).toFixed(1)} C`;
}

function textoSeguridad(ws) {
  if (ws.revocada) { return "Claves revocadas";}
  if (ws.incidencia) { return "Mensajes no comprensibles";}
  if (ws.conectado) { return "Autenticada (token válido)";}
  return "No autenticada"
}

async function actualizar() {
  const errores = [];

  let clima = {};
  try {
    clima = await pedir("weather");
  } catch (error) {
    errores.push(error.message);
  }

  try {
    const estaciones = await pedir("estaciones");
    rellenar("estaciones", estaciones.map((ws) => [
      ws.id, ws.ubicacion, ws.estado, textoSeguridad(ws),
      ws.estado === "REGANDO" ? ws.caudal : "-",
      ws.estado === "REGANDO" ? ws.volumen : "-",
      ws.estado === "REGANDO" ? ws.operario : "-",
      textoClima(clima[ws.id]),
      ws.alerta_clima || "-",
    ]));
  } catch (error) {
    errores.push(error.message);
  }

  try {
    const riegos = await pedir("riegos");
    rellenar("riegos", riegos.map((ws) => [ws.id, ws.operario, ws.caudal, ws.volumen]));
  } catch (error) {
    errores.push(error.message);
  }

  try {
    const operarios = await pedir("operarios");
    rellenar("operarios", operarios.map((op) => [op.id]));
  } catch (error) {
    errores.push(error.message);
  }

  try {
    const mensajes = await pedir("mensajes");
    document.getElementById("mensajes_central").textContent = mensajes.central.join("\n");
    document.getElementById("mensajes_clima").textContent = mensajes.clima.join("\n");
  } catch (error) {
    errores.push(error.message);
  }

  // Errores sin repetir (si API_Central cae, todas las peticiones dan el mismo)
  document.getElementById("errores").textContent = [...new Set(errores)].join(" | ");
}

actualizar();
setInterval(actualizar, 1000);