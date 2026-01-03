const http = require('http');
const crypto = require('crypto');

const PORT = process.env.PORT || 8080;
const clients = [];

const server = http.createServer((req, res) => {
    res.writeHead(200);
    res.end('Audio Meter Relay Server is Running');
});

server.on('upgrade', (req, socket, head) => {
    if (req.headers['upgrade'] !== 'websocket') {
        socket.destroy();
        return;
    }

    // Handle Handshake
    const key = req.headers['sec-websocket-key'];
    const digest = crypto.createHash('sha1')
        .update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11')
        .digest('base64');

    const headers = [
        'HTTP/1.1 101 Switching Protocols',
        'Upgrade: websocket',
        'Connection: Upgrade',
        'Sec-WebSocket-Accept: ' + digest
    ];

    socket.write(headers.join('\r\n') + '\r\n\r\n');

    // Check if client is already in list (cleanup)
    clients.push(socket);
    console.log("Client connected. Total:", clients.length);

    let accumulator = Buffer.alloc(0);

    socket.on('data', chunk => {
        // console.log(`[Server] TCP Chunk: ${chunk.length} bytes`);
        accumulator = Buffer.concat([accumulator, chunk]);

        // Loop to process all complete frames in buffer
        while (true) {
            if (accumulator.length < 2) break; // Need at least header

            let offset = 0;
            const firstByte = accumulator.readUInt8(offset++);
            const secondByte = accumulator.readUInt8(offset++);

            const masked = (secondByte & 0x80) !== 0;
            let payloadLen = secondByte & 0x7F;

            if (payloadLen === 126) {
                if (accumulator.length < offset + 2) break; // Wait for len
                payloadLen = accumulator.readUInt16BE(offset);
                offset += 2;
            } else if (payloadLen === 127) {
                if (accumulator.length < offset + 8) break; // Wait for len
                // Read last 4 bytes (ignore high 32 bits, assuming < 4GB)
                payloadLen = accumulator.readUInt32BE(offset + 4);
                offset += 8;
            }

            let maskKey = null;
            if (masked) {
                if (accumulator.length < offset + 4) break; // Wait for mask
                maskKey = accumulator.slice(offset, offset + 4);
                offset += 4;
            }

            // Check if we have the full payload
            if (accumulator.length < offset + payloadLen) break;

            // Extract Payload
            const payload = accumulator.slice(offset, offset + payloadLen);
            if (masked) {
                for (let i = 0; i < payload.length; i++) {
                    payload[i] ^= maskKey[i % 4];
                }
            }

            const opcode = firstByte & 0x0F;

            // Remove processed frame from accumulator
            accumulator = accumulator.slice(offset + payloadLen);

            // Opcode 8: Close
            if (opcode === 8) {
                closeSocket(socket);
                return;
            }

            // Opcode 1: Text, 2: Binary
            if (opcode === 1 || opcode === 2) {
                // Debug Log
                console.log(`[Server] Received frame. Opcode: ${opcode}, Length: ${payload.length}`);
                broadcast(socket, payload, opcode);
            }
        }
    });

    socket.on('end', () => closeSocket(socket));
    socket.on('error', (err) => {
        console.error("Socket Error:", err.message);
        closeSocket(socket);
    });
});

function closeSocket(socket) {
    const i = clients.indexOf(socket);
    if (i !== -1) {
        clients.splice(i, 1);
        console.log("Client disconnected. Total:", clients.length);
    }
    if (!socket.destroyed) socket.destroy();
}

function broadcast(sender, data, opcode) {
    let sentCount = 0;
    // Construct Frame
    // FIN=1, Opcode=passed
    const b1 = 0x80 | opcode;
    // Mask=0
    let b2 = 0;
    let lengthBytes = 0;

    // Determine length bytes
    if (data.length <= 125) {
        b2 |= data.length;
    } else if (data.length <= 65535) {
        b2 |= 126;
        lengthBytes = 2;
    } else {
        b2 |= 127;
        lengthBytes = 8;
    }

    const headerLen = 2 + lengthBytes;
    const frame = Buffer.alloc(headerLen + data.length);

    frame.writeUInt8(b1, 0);
    frame.writeUInt8(b2, 1);

    if (lengthBytes === 2) {
        frame.writeUInt16BE(data.length, 2);
    } else if (lengthBytes === 8) {
        // writeUInt32BE only supports 32 bit, so high part is 0 for our usage
        frame.writeUInt32BE(0, 2);
        frame.writeUInt32BE(data.length, 6);
    }

    data.copy(frame, headerLen);

    // Send to all OTHER clients
    clients.forEach(client => {
        // if (client !== sender && !client.destroyed) { // Relay to others? Or all? 
        // For mirroring, Sender is Host. We want to send to everyone else.
        if (client !== sender && !client.destroyed) {
            client.write(frame);
            sentCount++;
        }
    });
    if (Math.random() < 0.05) console.log(`[Server] Relayed to ${sentCount} clients`);
}

server.listen(PORT, '0.0.0.0', () => {
    console.log(`WebSocket Relay Server listening on port ${PORT}`);

    // Server Heartbeat
    setInterval(() => {
        const msg = JSON.stringify({ type: 'sys', msg: 'alive', t: Date.now() });
        const payload = Buffer.from(msg);
        // Opcode 1 = Text
        broadcast(null, payload, 1);
    }, 3000);
});
