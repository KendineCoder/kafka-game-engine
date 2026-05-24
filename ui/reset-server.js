const http = require('http');
const { exec } = require('child_process');
const path = require('path');

const server = http.createServer((req, res) => {
    // Add CORS headers
    res.setHeader('Access-Control-Allow-Origin', '*');
    res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
    res.setHeader('Access-Control-Allow-Headers', 'Content-Type');

    if (req.method === 'OPTIONS') {
        res.writeHead(200);
        res.end();
        return;
    }

    if (req.url === '/reset' && req.method === 'POST') {
        console.log("Reset requested from UI. Restarting Docker containers (docker-compose down -v && docker-compose up -d)...");
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ status: 'restarting' }));

        const composeDir = path.join(__dirname, '../option-a');
        exec('docker-compose down -v && docker-compose up -d', { cwd: composeDir }, (error, stdout, stderr) => {
            if (error) {
                console.error(`Error during restart: ${error}`);
                return;
            }
            console.log(`Docker restart complete.\nStdout:\n${stdout}\nStderr:\n${stderr}`);
        });
    } else {
        res.writeHead(404);
        res.end();
    }
});

server.listen(8090, () => {
    console.log('===================================================');
    console.log('RESET SERVER LISTENING ON PORT 8090');
    console.log('Keep this window open. When you click "Start Game"');
    console.log('in the UI, this script will restart the backend.');
    console.log('===================================================');
});
