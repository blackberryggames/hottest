/**
 * YouTube Viewer — Express server
 * Uses yt-dlp to download videos to a local cache, then serves with Range support.
 */

import express from "express";
import { spawn } from "child_process";
import fs from "fs";
import path from "path";
import os from "os";
import { fileURLToPath } from "url";
import { pipeline } from "stream/promises";
import { Readable } from "stream";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const app = express();
const PORT = process.env.PORT || 8080;

const CACHE_DIR = path.join(os.tmpdir(), "yt-cache");
fs.mkdirSync(CACHE_DIR, { recursive: true });

const inFlight = new Map();  // key -> Promise<filePath>
const dlErrors = new Map();  // key -> error message

const CORS = {
  "Access-Control-Allow-Origin": "*",
  "Access-Control-Allow-Methods": "GET, OPTIONS",
  "Access-Control-Allow-Headers": "Range, Content-Type",
  "Access-Control-Expose-Headers": "Content-Length, Content-Range, Accept-Ranges",
};

app.use((req, res, next) => {
  Object.entries(CORS).forEach(([k, v]) => res.setHeader(k, v));
  if (req.method === "OPTIONS") return res.sendStatus(204);
  next();
});

app.use(express.static(path.join(__dirname, "public")));

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------
function runYtdlp(args) {
  return new Promise((resolve, reject) => {
    const proc = spawn("yt-dlp", args);
    let out = "", err = "";
    proc.stdout.on("data", d => { out += d; });
    proc.stderr.on("data", d => { err += d; process.stdout.write(d); });
    proc.on("error", e => reject(new Error(`yt-dlp not found: ${e.message}`)));
    proc.on("close", code => {
      if (code === 0) resolve(out.trim());
      else reject(new Error(`yt-dlp (${code}): ${err.slice(-400)}`));
    });
  });
}

const FMT = {
  "360p":  "18/best[height<=360][ext=mp4]/best[height<=360]",
  "720p":  "22/best[height<=720][ext=mp4]/best[height<=720]",
  "1080p": "bestvideo[height<=1080]+bestaudio[ext=m4a]/best[height<=1080]",
};

async function downloadVideo(videoId, quality) {
  const key = `${videoId}_${quality}`;
  const filePath = path.join(CACHE_DIR, `${key}.mp4`);

  if (fs.existsSync(filePath) && fs.statSync(filePath).size > 0) return filePath;
  if (inFlight.has(key)) return inFlight.get(key);

  const job = (async () => {
    const fmt = FMT[quality] || FMT["360p"];
    await runYtdlp([
      "--no-warnings",
      "-f", fmt,
      "--merge-output-format", "mp4",
      "-o", filePath,
      "--",
      `https://www.youtube.com/watch?v=${videoId}`,
    ]);
    if (!fs.existsSync(filePath) || fs.statSync(filePath).size === 0) {
      throw new Error("Download produced no output file");
    }
    return filePath;
  })();

  inFlight.set(key, job);
  try {
    return await job;
  } finally {
    inFlight.delete(key);
  }
}

function serveFile(filePath, req, res) {
  const stat = fs.statSync(filePath);
  const total = stat.size;
  res.setHeader("Content-Type", "video/mp4");
  res.setHeader("Accept-Ranges", "bytes");
  res.setHeader("Cache-Control", "public, max-age=3600");
  Object.entries(CORS).forEach(([k, v]) => res.setHeader(k, v));

  const range = req.headers["range"];
  if (range) {
    const m = /bytes=(\d*)-(\d*)/.exec(range);
    let start = m?.[1] ? parseInt(m[1]) : 0;
    let end   = m?.[2] ? parseInt(m[2]) : total - 1;
    if (isNaN(start) || start < 0) start = 0;
    if (isNaN(end)   || end >= total) end = total - 1;
    if (start > end) { start = 0; end = total - 1; }
    res.status(206);
    res.setHeader("Content-Range", `bytes ${start}-${end}/${total}`);
    res.setHeader("Content-Length", end - start + 1);
    fs.createReadStream(filePath, { start, end }).pipe(res);
  } else {
    res.status(200);
    res.setHeader("Content-Length", total);
    fs.createReadStream(filePath).pipe(res);
  }
}

// ---------------------------------------------------------------------------
// GET /search?q=QUERY
// ---------------------------------------------------------------------------
app.get("/search", async (req, res) => {
  const query = req.query.q;
  if (!query) return res.status(400).json({ error: "Missing query" });

  const API_KEY = "AIzaSyAO_FJ2SlqU8Q4STEHLGCilw_Y9_11qcW8";
  const endpoint = `https://www.youtube.com/youtubei/v1/search?key=${API_KEY}&prettyPrint=false`;

  try {
    const r = await fetch(endpoint, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
        "X-YouTube-Client-Name": "1",
        "X-YouTube-Client-Version": "2.20231121.08.00",
        "Origin": "https://www.youtube.com",
        "Referer": "https://www.youtube.com/",
      },
      body: JSON.stringify({
        query,
        context: {
          client: { clientName: "WEB", clientVersion: "2.20231121.08.00", hl: "en", gl: "US" },
        },
      }),
    });

    if (!r.ok) throw new Error(`YouTube returned ${r.status}`);
    const data = await r.json();

    const sections =
      data?.contents?.twoColumnSearchResultsRenderer?.primaryContents?.sectionListRenderer?.contents ||
      data?.contents?.sectionListRenderer?.contents || [];

    const results = [];
    for (const section of sections) {
      for (const item of (section?.itemSectionRenderer?.contents || [])) {
        const vr = item.videoRenderer;
        if (!vr?.videoId) continue;
        results.push({
          id: vr.videoId,
          title: vr.title?.runs?.[0]?.text || "Unknown",
          channel: vr.ownerText?.runs?.[0]?.text || "Unknown",
          thumbnail: vr.thumbnail?.thumbnails?.slice(-1)?.[0]?.url ||
            `https://i.ytimg.com/vi/${vr.videoId}/hqdefault.jpg`,
          duration: vr.lengthText?.simpleText || "",
          views: vr.viewCountText?.simpleText || "",
        });
      }
    }
    res.json(results);
  } catch (err) {
    res.status(502).json({ error: `Search failed: ${err.message}` });
  }
});

// ---------------------------------------------------------------------------
// GET /prepare?v=VIDEO_ID&q=360p — kick off download, report readiness
// ---------------------------------------------------------------------------
app.get("/prepare", (req, res) => {
  const videoId = req.query.v;
  const quality = req.query.q || "360p";
  if (!videoId || !/^[a-zA-Z0-9_-]{11}$/.test(videoId)) {
    return res.status(400).json({ error: "Bad video ID" });
  }

  const key = `${videoId}_${quality}`;
  const filePath = path.join(CACHE_DIR, `${key}.mp4`);

  if (fs.existsSync(filePath) && fs.statSync(filePath).size > 0) {
    return res.json({ ready: true });
  }
  if (dlErrors.has(key)) {
    const msg = dlErrors.get(key);
    dlErrors.delete(key);
    return res.status(502).json({ ready: false, error: msg });
  }
  if (!inFlight.has(key)) {
    downloadVideo(videoId, quality).catch(e => {
      console.error("download error:", e.message);
      dlErrors.set(key, e.message);
    });
  }
  res.json({ ready: false });
});

// ---------------------------------------------------------------------------
// GET /stream?v=VIDEO_ID&q=360p — wait for download, serve file
// ---------------------------------------------------------------------------
app.get("/stream", async (req, res) => {
  const videoId = req.query.v;
  const quality = req.query.q || "360p";
  if (!videoId || !/^[a-zA-Z0-9_-]{11}$/.test(videoId)) {
    return res.status(400).json({ error: "Bad video ID" });
  }
  try {
    const filePath = await downloadVideo(videoId, quality);
    serveFile(filePath, req, res);
  } catch (err) {
    if (!res.headersSent) res.status(502).json({ error: err.message });
  }
});

// ---------------------------------------------------------------------------
// GET /info?v=VIDEO_ID — video title/thumbnail for display
// ---------------------------------------------------------------------------
app.get("/info", async (req, res) => {
  const videoId = req.query.v;
  if (!videoId || !/^[a-zA-Z0-9_-]{11}$/.test(videoId)) {
    return res.status(400).json({ error: "Bad video ID" });
  }
  try {
    const json = await runYtdlp([
      "--no-warnings",
      "--dump-json",
      "--skip-download",
      "--",
      `https://www.youtube.com/watch?v=${videoId}`,
    ]);
    const d = JSON.parse(json);
    res.json({
      id: videoId,
      title: d.title || "Unknown",
      author: d.uploader || d.channel || "Unknown",
      duration: d.duration || 0,
      thumbnail: `https://i.ytimg.com/vi/${videoId}/hqdefault.jpg`,
    });
  } catch (err) {
    res.status(502).json({ error: err.message });
  }
});

app.listen(PORT, () => console.log(`Listening on :${PORT}`));
