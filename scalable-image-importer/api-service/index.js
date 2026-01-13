const express = require('express');
const { Pool } = require('pg');
const { Queue } = require('bullmq');
const cors = require('cors');
require('dotenv').config();

const app = express();
app.use(express.json());
app.use(cors());

// Database Connection
const pool = new Pool({
    user: process.env.DB_USER,
    host: process.env.DB_HOST,
    database: process.env.DB_NAME,
    password: process.env.DB_PASSWORD,
    port: 5432,
});

// Initialize Table (Simple migration logic)
pool.query(`
    CREATE TABLE IF NOT EXISTS images (
        id SERIAL PRIMARY KEY,
        name VARCHAR(255),
        google_drive_id VARCHAR(255) UNIQUE,
        size BIGINT,
        mime_type VARCHAR(100),
        storage_path TEXT,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    )
`).catch(err => console.error("DB Init Error:", err));

// Message Queue connection
const importQueue = new Queue('image-import', {
    connection: {
        host: process.env.REDIS_HOST,
        port: process.env.REDIS_PORT
    }
});

// POST /import/google-drive [cite: 10]
app.post('/import/google-drive', async (req, res) => {
    const { url } = req.body;
    if (!url) return res.status(400).json({ error: "URL is required" });

    // Basic extraction of ID from URL (Regex can be improved)
    // Matches: /folders/123456...
    const match = url.match(/folders\/([-a-zA-Z0-9_]+)/);
    const folderId = match ? match[1] : null;

    if (!folderId) return res.status(400).json({ error: "Invalid Google Drive Folder URL" });

    // Add job to queue
    await importQueue.add('import-folder', { folderId });

    res.json({ message: "Import started", folderId });
});

// GET /images [cite: 22]
app.get('/images', async (req, res) => {
    try {
        const result = await pool.query('SELECT * FROM images ORDER BY created_at DESC');
        res.json(result.rows);
    } catch (err) {
        res.status(500).json({ error: err.message });
    }
});

app.listen(3000, () => console.log('API Service running on port 3000'));