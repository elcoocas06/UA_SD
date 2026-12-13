# WM_W y OpenWeather

Oficina meteorológica: consulta del clima cada 4 segundos, alertas de helada y cambio de ciudades en tiempo de ejecución.

### Prompt 1

> como hago WM_W.py

**Uso:** estructura de WM_W por partes (consulta a OpenWeather, evaluación de la temperatura, avisos a API_Central y menú), para escribirlo paso a paso.

### Prompt 2

> el fichero de ciudades no puede ser un txt? y la url de openweather esta mal

(Se adjuntaron capturas del error 401 de OpenWeather.)

**Uso:** se eligió un fichero JSON (estación → ciudad) y se corrigió la consulta: la URL sin parámetros da 401, hacen falta `q`, `appid` y `units=metric`.

### Prompt 3

> solo necesito la temperatura

**Uso:** simplificar `consultar_clima` para que solo devuelva `main.temp` y la alerta sea únicamente por helada (temperatura menor de 0 ºC).

### Prompt 4

> y como hago lo del clima de openweather

**Uso:** pasos para el día de la corrección: dónde va la API key, comando para lanzar WM_W en el PC 1 y cómo provocar y cancelar una alerta cambiando la ciudad.

### Prompt 5

> respecto a lo de la api key, el profe dijo que es una clave de 32 caracteres y que ya cambiandole el ultimo, tendria que dar error al consultar con openweather y ya al volver a cambiar ese ultimo caracter por el bueno, tendria que resolverse el problema. entonces es lo que hemos hecho? porque yo entiendo que al poner una api key nueva con que le pongas un numero ya la has cambiado, pero si no tienes la original no la puedes cambiar. 

**Uso:** se pasó de leer la API key de una variable de entorno (solo al arrancar) a leerla del fichero `config/api_key.txt` en cada ciclo, montado con `-v`. Así se puede cambiar un carácter, ver el error "API key no válida" y recuperarse sin reiniciar WM_W.

