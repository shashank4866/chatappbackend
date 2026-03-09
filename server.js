const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const cors = require('cors');
const sqlite3 = require('sqlite3').verbose();
const path = require('path');

const app = express();
app.use(cors());
app.use(express.json());

const server = http.createServer(app);

const io = new Server(server, {
    cors: {
        origin: process.env.CORS_ORIGIN || "*",
        methods: ["GET", "POST"]
    }
});

// --- Database Setup ---
const dbPath = path.resolve(__dirname, 'chat.db');
const db = new sqlite3.Database(dbPath, (err) => {
    if (err) console.error("Database opening error: ", err);
});

// Initialize Tables
db.serialize(() => {
    db.run(`CREATE TABLE IF NOT EXISTS users (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    username TEXT UNIQUE NOT NULL
  )`);

    db.run(`CREATE TABLE IF NOT EXISTS messages (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    sender_id INTEGER,
    receiver_id INTEGER,
    text TEXT,
    timestamp DATETIME DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY(sender_id) REFERENCES users(id),
    FOREIGN KEY(receiver_id) REFERENCES users(id)
  )`);
});

// --- In-Memory State ---
// Map username to socket.id
const activeUsers = new Map();

// --- API Endpoints ---
// Simple login/register: just returns the user ID or creates a new one
app.post('/login', (req, res) => {
    const { username } = req.body;
    if (!username) return res.status(400).json({ error: "Username required" });

    db.get("SELECT id, username FROM users WHERE username = ?", [username], (err, row) => {
        if (err) return res.status(500).json({ error: err.message });

        if (row) {
            res.json(row);
        } else {
            db.run("INSERT INTO users (username) VALUES (?)", [username], function (err) {
                if (err) return res.status(500).json({ error: err.message });
                res.json({ id: this.lastID, username });
            });
        }
    });
});

// Get all users (contacts)
app.get('/users', (req, res) => {
    db.all("SELECT id, username FROM users", [], (err, rows) => {
        if (err) return res.status(500).json({ error: err.message });

        // Check who is online
        const usersWithStatus = rows.map(u => ({
            ...u,
            isOnline: activeUsers.has(u.username)
        }));
        res.json(usersWithStatus);
    });
});

// Get chat history between two users
app.get('/messages/:user1/:user2', (req, res) => {
    const { user1, user2 } = req.params;

    const query = `
    SELECT m.id, m.text, m.timestamp, s.username as sender, r.username as receiver 
    FROM messages m
    JOIN users s ON m.sender_id = s.id
    JOIN users r ON m.receiver_id = r.id
    WHERE (s.username = ? AND r.username = ?) OR (s.username = ? AND r.username = ?)
    ORDER BY m.timestamp ASC
  `;

    db.all(query, [user1, user2, user2, user1], (err, rows) => {
        if (err) return res.status(500).json({ error: err.message });
        res.json(rows);
    });
});

// --- WebSockets Logic ---
io.on('connection', (socket) => {
    console.log(`Socket connected: ${socket.id}`);

    // User logs in with socket
    socket.on('register_user', (username) => {
        activeUsers.set(username, socket.id);
        socket.username = username; // Store on the socket object for disconnect
        console.log(`${username} registered with socket ${socket.id}`);

        // Broadcast updated user list (specifically the online status changes)
        io.emit('online_users_update', Array.from(activeUsers.keys()));
    });

    // Handle private messages
    socket.on('private_message', (data) => {
        // data: { sender: 'Alice', receiver: 'Bob', text: 'Hello!' }
        console.log('Private message:', data);

        // Save to database
        const insertQuery = `
      INSERT INTO messages (sender_id, receiver_id, text) 
      VALUES (
        (SELECT id FROM users WHERE username = ?), 
        (SELECT id FROM users WHERE username = ?), 
        ?
      )
    `;

        db.run(insertQuery, [data.sender, data.receiver, data.text], function (err) {
            if (err) {
                console.error("Failed to save message:", err);
                return;
            }

            const savedMessage = {
                id: this.lastID,
                sender: data.sender,
                receiver: data.receiver,
                text: data.text,
                timestamp: new Date().toISOString()
            };

            // Send to recipient if they are online
            const receiverSocketId = activeUsers.get(data.receiver);
            if (receiverSocketId) {
                io.to(receiverSocketId).emit('receive_message', savedMessage);
            }

            // Also send it back to the sender so they can render it knowing it successfully sent
            socket.emit('message_sent_confirm', savedMessage);
        });
    });

    // Handle typing indicators
    socket.on('typing_start', (data) => {
        console.log(`Typing Start: ${data.sender} -> ${data.receiver}`);
        const receiverSocketId = activeUsers.get(data.receiver);
        if (receiverSocketId) {
            io.to(receiverSocketId).emit('typing_start', { sender: data.sender });
        }
    });

    socket.on('typing_stop', (data) => {
        console.log(`Typing Stop: ${data.sender} -> ${data.receiver}`);
        const receiverSocketId = activeUsers.get(data.receiver);
        if (receiverSocketId) {
            io.to(receiverSocketId).emit('typing_stop', { sender: data.sender });
        }
    });

    // Handle message deletion
    socket.on('delete_message', (data) => {
        // data: { messageId: 123, sender: 'Alice', receiver: 'Bob' }
        console.log(`Delete Message ID: ${data.messageId} by ${data.sender}`);

        db.run("DELETE FROM messages WHERE id = ?", [data.messageId], function (err) {
            if (err) {
                console.error("Failed to delete message:", err);
                return;
            }

            // Notify the recipient so it disappears on their end too
            const receiverSocketId = activeUsers.get(data.receiver);
            if (receiverSocketId) {
                io.to(receiverSocketId).emit('message_deleted', {
                    messageId: data.messageId,
                    sender: data.sender,
                    receiver: data.receiver
                });
            }
        });
    });

    socket.on('disconnect', () => {
        if (socket.username) {
            activeUsers.delete(socket.username);
            console.log(`${socket.username} disconnected.`);
            io.emit('online_users_update', Array.from(activeUsers.keys()));
        }
    });
});

const PORT = process.env.PORT || 3001;
server.listen(PORT, () => {
    console.log(`🚀 WhatsApp-style Backend server running on port ${PORT}`);
});
