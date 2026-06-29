const http = require('http');
const { URL } = require('url');
const fs = require('fs').promises;
const path = require('path');

const PORT = 3000;
const DB_PATH = path.join(__dirname, 'historial_sensores.json');

// Mantener conexiones activas de la página web para enviar datos en tiempo real
let clientesWeb = [];

async function inicializarBD() {
    try {
        await fs.access(DB_PATH);
    } catch {
        await fs.writeFile(DB_PATH, JSON.stringify({ lecturas: [], alertas: [] }, null, 2));
    }
}

async function leerBD() {
    const data = await fs.readFile(DB_PATH, 'utf-8');
    return JSON.parse(data);
}

async function guardarBD(datos) {
    await fs.writeFile(DB_PATH, JSON.stringify(datos, null, 2));
}

// Función central para procesar cualquier lectura (venga de un sensor real o virtual)
async function procesarLectura(sensorId, temperatura) {
    const db = await leerBD();
    const nuevaLectura = {
        id: db.lecturas.length + 1,
        sensor_id: sensorId,
        temperatura: parseFloat(temperatura),
        timestamp: new Date().toISOString()
    };

    db.lecturas.push(nuevaLectura);

    // LÓGICA DE VALIDACIÓN: Buscar últimas 3 lecturas de este sensor específico
    const lecturasSensor = db.lecturas.filter(l => l.sensor_id === sensorId).slice(-3);
    
    let alertaDisparada = null;
    if (lecturasSensor.length === 3 && lecturasSensor.every(l => l.temperatura > 80)) {
        // Verificar si la última alerta registrada ya fue por esto para no duplicar masivamente
        const ultimaAlerta = db.alertas.filter(a => a.sensor_id === sensorId).pop();
        const hacePoco = ultimaAlerta ? (new Date() - new Date(ultimaAlerta.timestamp)) < 5000 : false;

        if (!hacePoco) {
            alertaDisparada = {
                id: db.alertas.length + 1,
                sensor_id: sensorId,
                mensaje: `Alerta Critica: Sensor ${sensorId} supero los 80C por 3 lecturas consecutivas.`,
                timestamp: new Date().toISOString()
            };
            db.alertas.push(alertaDisparada);
            console.log(`[ALERTA] ${alertaDisparada.mensaje}`);
        }
    }

    await guardarBD(db);

    // Transmitir los datos inmediatamente a todas las pestañas web abiertas
    clientesWeb.forEach(res => {
        res.write(`data: ${JSON.stringify({ lectura: nuevaLectura, alerta: alertaDisparada })}\n\n`);
    });
}

// --- SIMULADOR DE SENSOR VIRTUAL ---
// Cada 3 segundos genera variaciones aleatorias para el Sensor Virtual (ID: 99)
setInterval(() => {
    // Genera una temperatura base entre 65°C y 85°C para simular picos térmicos
    const temperaturaSimulada = (65 + Math.random() * 20).toFixed(1);
    procesarLectura("Sensor_Virtual_99", temperaturaSimulada).catch(err => console.error(err));
}, 3000);


const server = http.createServer(async (req, res) => {
    res.setHeader('Access-Control-Allow-Origin', '*');
    res.setHeader('Access-Control-Allow-Methods', 'POST, GET, OPTIONS');
    res.setHeader('Access-Control-Allow-Headers', 'Content-Type');

    if (req.method === 'OPTIONS') {
        res.writeHead(200);
        res.end();
        return;
    }

    const reqUrl = new URL(req.url, `http://${req.headers.host}`);

    // CANAL TIEMPO REAL (SSE): GET /api/telemetria/stream
    if (reqUrl.pathname === '/api/telemetria/stream' && req.method === 'GET') {
        res.writeHead(200, {
            'Content-Type': 'text/event-stream',
            'Cache-Control': 'no-cache',
            'Connection': 'keep-alive'
        });
        
        clientesWeb.push(res);
        
        req.on('close', () => {
            clientesWeb = clientesWeb.filter(c => c !== res);
        });
        return;
    }

    // ENTRADA SENSOR REAL: POST /api/telemetria/lectura
    // Aquí es donde un sensor de hardware real (o tu propio frontend) envía datos
    if (reqUrl.pathname === '/api/telemetria/lectura' && req.method === 'POST') {
        let body = '';
        req.on('data', chunk => { body += chunk.toString(); });
        req.on('end', async () => {
            try {
                const { sensor_id, temperatura } = JSON.parse(body);
                if (!sensor_id || temperatura === undefined) {
                    res.writeHead(400, { 'Content-Type': 'application/json' });
                    res.end(JSON.stringify({ error: "Datos incompletos" }));
                    return;
                }

                await procesarLectura(sensor_id.trim(), temperatura);

                res.writeHead(200, { 'Content-Type': 'application/json' });
                res.end(JSON.stringify({ status: "Lectura procesada con exito" }));
            } catch (e) {
                res.writeHead(400, { 'Content-Type': 'text/plain' });
                res.end("JSON Invalido");
            }
        });
        return;
    }

    // HISTORIAL INICIAL: GET /api/telemetria/historial
    if (reqUrl.pathname === '/api/telemetria/historial' && req.method === 'GET') {
        const db = await leerBD();
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify(db));
        return;
    }

    res.writeHead(404, { 'Content-Type': 'text/plain' });
    res.end('Ruta no encontrada');
});

inicializarBD().then(() => {
    server.listen(PORT, () => {
        console.log(`Servidor IoT corriendo en http://localhost:${PORT}`);
        console.log(`Sensor Virtual ID: Sensor_Virtual_99 activo emitiendo cada 3 segundos...`);
    });
});