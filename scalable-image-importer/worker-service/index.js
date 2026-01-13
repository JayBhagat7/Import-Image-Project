const { Worker } = require('bullmq');
const { Pool } = require('pg');
const { google } = require('googleapis');
const { S3Client } = require('@aws-sdk/client-s3');
const { Upload } = require('@aws-sdk/lib-storage');
require('dotenv').config();

// DB Connection
const pool = new Pool({
    user: process.env.DB_USER,
    host: process.env.DB_HOST,
    database: process.env.DB_NAME,
    password: process.env.DB_PASSWORD,
    port: 5432,
});

// S3 Client
const s3 = new S3Client({
    region: process.env.AWS_REGION,
    credentials: {
        accessKeyId: process.env.AWS_ACCESS_KEY_ID,
        secretAccessKey: process.env.AWS_SECRET_ACCESS_KEY,
    }
});

// Google Drive Auth
const auth = new google.auth.GoogleAuth({
    keyFile: '/app/service-account.json',
    scopes: ['https://www.googleapis.com/auth/drive.readonly'],
});
const drive = google.drive({ version: 'v3', auth });

async function processImport(job) {
    const { folderId } = job.data;
    console.log(`Processing folder: ${folderId}`);

    let pageToken = null;
    
    // Loop for pagination (Scalability for 10k+ images) 
    do {
        const res = await drive.files.list({
            q: `'${folderId}' in parents and mimeType contains 'image/' and trashed = false`,
            fields: 'nextPageToken, files(id, name, mimeType, size)',
            pageSize: 100, // Fetch in batches
            pageToken: pageToken
        });

        const files = res.data.files;
        pageToken = res.data.nextPageToken;

        console.log(`Found ${files.length} images. Processing batch...`);

        // Process files in parallel batches
        await Promise.all(files.map(file => processFile(file)));
        
    } while (pageToken);
    
    console.log("Folder processing complete.");
}

async function processFile(file) {
    try {
        // Check if exists to be idempotent [cite: 40]
        const check = await pool.query('SELECT id FROM images WHERE google_drive_id = $1', [file.id]);
        if (check.rows.length > 0) return; 

        console.log(`Downloading: ${file.name}`);

        // Stream from Drive
        const response = await drive.files.get(
            { fileId: file.id, alt: 'media' },
            { responseType: 'stream' }
        );

        // Stream to S3 (No disk usage)
        const upload = new Upload({
            client: s3,
            params: {
                Bucket: process.env.S3_BUCKET_NAME,
                Key: `imports/${file.id}_${file.name}`,
                Body: response.data,
                ContentType: file.mimeType
            }
        });

        const result = await upload.done();
        const s3Location = result.Location;

        // Save to DB [cite: 15]
        await pool.query(
            'INSERT INTO images (name, google_drive_id, size, mime_type, storage_path) VALUES ($1, $2, $3, $4, $5)',
            [file.name, file.id, file.size || 0, file.mimeType, s3Location]
        );

        console.log(`Processed ${file.name}`);
    } catch (error) {
        console.error(`Failed to process ${file.name}:`, error.message);
    }
}

// Worker Setup
const worker = new Worker('image-import', processImport, {
    connection: {
        host: process.env.REDIS_HOST,
        port: process.env.REDIS_PORT
    },
    concurrency: 5 // Limit concurrent downloads to save memory
});

console.log("Worker started...");