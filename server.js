import express from 'express';
import { Server } from 'socket.io';
import http from 'http';
import path from 'path';
import fs from 'fs';
import { spawn } from 'child_process';
import crypto from 'crypto';
import PQueue from 'p-queue';
import { fileURLToPath } from 'url';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const app = express();
const server = http.createServer(app);
const io = new Server(server);

const PORT = process.env.PORT || 3000;
const DOWNLOAD_DIR = path.resolve(__dirname, 'downloads');

// Crée dossier downloads si absent
if (!fs.existsSync(DOWNLOAD_DIR)) {
    fs.mkdirSync(DOWNLOAD_DIR, { recursive: true });
}

// Queue avec 5 tâches max simultanées
const queue = new PQueue({ concurrency: 5 });

let totalClicks = 0;
let connectedUsers = 0;

app.use(express.static(path.join(__dirname, 'public')));

// Serveur sert le MP3 et supprime après téléchargement
app.get('/download/:filename', (req, res) => {
    const filename = req.params.filename;

    if (!/^audio_[a-f0-9]{12}\.mp3$/.test(filename)) {
        return res.status(400).send('Nom de fichier invalide');
    }

    const filePath = path.join(DOWNLOAD_DIR, filename);

    if (!fs.existsSync(filePath)) {
        return res.status(404).send('Fichier non trouvé');
    }

    res.download(filePath, filename, (err) => {
        if (err) console.error('Erreur lors du téléchargement:', err);
        fs.unlink(filePath, (unlinkErr) => {
            if (unlinkErr) console.error('Erreur suppression fichier:', unlinkErr);
            else console.log('Fichier supprimé après téléchargement:', filename);
        });
    });
});

// Gestion connexions Socket.IO
io.on('connection', (socket) => {
    connectedUsers++;
    io.emit('updateUsers', connectedUsers);

    socket.on('disconnect', () => {
        connectedUsers--;
        io.emit('updateUsers', connectedUsers);
    });

    socket.on('clickEvent', () => {
        totalClicks++;
        io.emit('updateClicks', totalClicks);
    });

    socket.on('startConversion', (videoUrl) => {
        // Ajoute la conversion dans la queue
        queue.add(() => convertVideo(socket, videoUrl));
    });
});

function getUniqueFileName() {
    return `audio_${crypto.randomBytes(6).toString('hex')}.mp3`;
}

function convertVideo(socket, videoUrl) {
    return new Promise((resolve, reject) => {
        if (!videoUrl || typeof videoUrl !== 'string') {
            socket.emit('conversionError', 'URL invalide.');
            return reject(new Error('URL invalide'));
        }
        if (!videoUrl.match(/^(https?:\/\/)?(www\.)?(youtube\.com|youtu\.be)/)) {
            socket.emit('conversionError', "Seules les vidéos YouTube sont supportées.");
            return reject(new Error('Video non YouTube'));
        }

        const outputFile = getUniqueFileName();
        const outputPath = path.join(DOWNLOAD_DIR, outputFile);

        socket.emit('conversionUpdate', 'Extraction audio en cours...');

        const ytDlp = spawn('yt-dlp', ['-f', 'bestaudio', '-o', '-', videoUrl], { stdio: ['ignore', 'pipe', 'pipe'] });

        ytDlp.stderr.setEncoding('utf8');
        ytDlp.stderr.on('data', (data) => {
            if (data.toLowerCase().includes('error')) {
                socket.emit('conversionError', 'Erreur yt-dlp : ' + data.trim());
            } else {
                socket.emit('conversionUpdate', data.trim());
            }
        });

        const ffmpeg = spawn('ffmpeg', [
            '-i', 'pipe:0',
            '-vn',
            '-codec:a', 'libmp3lame',
            '-qscale:a', '2',
            outputPath
        ], { stdio: ['pipe', 'ignore', 'pipe'] });

        ffmpeg.stderr.setEncoding('utf8');
        ffmpeg.stderr.on('data', (data) => {
            if (data.toLowerCase().includes('error')) {
                socket.emit('conversionError', 'Erreur ffmpeg : ' + data.trim());
            } else if (data.toLowerCase().includes('size=')) {
                socket.emit('conversionUpdate', data.trim());
            }
        });

        ytDlp.stdout.pipe(ffmpeg.stdin);

        ytDlp.on('error', (err) => {
            socket.emit('conversionError', 'Erreur yt-dlp : ' + err.message);
            reject(err);
        });
        ffmpeg.on('error', (err) => {
            socket.emit('conversionError', 'Erreur ffmpeg : ' + err.message);
            reject(err);
        });

        ffmpeg.on('close', (code) => {
            if (code === 0) {
                socket.emit('conversionDone', outputFile);
                // Suppression programmée au cas où user ne télécharge pas
                setTimeout(() => {
                    if (fs.existsSync(outputPath)) {
                        fs.unlink(outputPath, (e) => {
                            if (e) console.error('Suppression fichier timeout error:', e);
                            else console.log('Fichier supprimé après timeout:', outputFile);
                        });
                    }
                }, 10 * 60 * 1000);
                resolve();
            } else {
                socket.emit('conversionError', `Conversion échouée (code retour ffmpeg ${code}).`);
                reject(new Error(`ffmpeg exit code ${code}`));
            }
        });
    });
}

server.listen(PORT, () => {
    console.log(`Serveur lancé sur http://localhost:${PORT}`);
    console.log('Assure-toi que yt-dlp et ffmpeg sont installés et accessibles en ligne de commande.');
});
