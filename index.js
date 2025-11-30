const express = require('express');
const bodyParser = require('body-parser');
const http = require('http');
const socketIO = require('socket.io');
const chatRoutes = require('./src/routes/chatRoutes');
const socketHandler = require('./src/handlers/socketHandler');
const { consume } = require('./src/kafka/consumer');
const { startServer, handleShutdown } = require('./src/handlers/serverHandler');

const app = express();
const server = http.createServer(app);
const io = socketIO(server);

const PORT = process.env.PORT || 3000;

app.use(bodyParser.json());
app.use('/api', chatRoutes);
app.use(express.static('public'));

socketHandler(io);

consume(io).then(r => {
    console.log("Consumer funcionando")
}).catch(err => {
    console.log("Ocorreu um erro ", err)
});

(async () => {
    const srv = await startServer(PORT, server);
    await handleShutdown(srv);
})();
