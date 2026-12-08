const express = require("express");

const port = process.env.PORT || 8080;
const API_CENTRAL = process.env.API_CENTRAL || "http://localhost:3000";

const appSD = express();

// la pagina (index.html y app.js) está en la carpeta public
appSD.use(express.static("public"));

// el navegador pide /api/estaciones y el Front se lo pide a API_Central
appSD.get("/api/:recurso", async(request, response) => {
    try {
        const respuesta = await fetch(`${API_CENTRAL}/${request.params.recurso}`, {signal: AbortSignal.timeout(3000)});
        response.status(respuesta.status).json(await respuesta.json());
    } catch (error) {
        response.status(502).json({error: "API_Central no disponible"});
    }
});
appSD.listen(port, () => {
    console.log(`Front en http://localhost:${port} (API_Central: ${API_CENTRAL})`);
});