import express from "express";
import { Readable } from "stream";
import { pipeline } from "stream/promises";
import { spawn } from "child_process";
import fs from "fs";
import path from "path";
import os from "os";
import { fileURLToPath } from "url";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const app = express();
const PORT = process.env.PORT || 8080;

const CACHE_DIR = path.join(os.tmpdir(), "yt-cache");
fs.mkdirSync(CACHE_DIR, { recursive: true });

const inFlight = new Map();  // key -> Promise<filePath>  (1080p mux jobs)
const dlErrors  = new Map(); // key -> error string
const urlCache  = new Map(); // key -> { url, exp }

const API_KEY = "AIzaSyAO_FJ2SlqU8Q4STEHLGCilw_Y9_11qcW8";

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
// YouTube internal player API — tries IOS client, falls back to ANDROID
// ---------------------------------------------------------------------------
const CLIENTS = [
  {
    headers: {
      "User-Agent": "com.google.ios.youtube/19.29.1 (iPhone16,2; U; CPU iOS 17_5_1 like Mac OS X;)",
      "X-YouTube-Client-Name": "5",
      "X-YouTube-Client-Version": "19.29.1",
    },
    context: {
      client: {
        clientName: "IOS",
        clientVersion: "19.29.1",
        deviceModel: "iPhone16,2",
        osVersion: "17.5.1.21F90",
        hl: "en", gl: "US",
      },
    },
  },
  {
    headers: {
      "User-Agent": "com.google.android.youtube/17.36.4 (Linux; U; Android 12; GB) gzip",
      "X-YouTube-Client-Name": "3",
      "X-YouTube-Client-Version": "17.36.4",
    },
    context: {
      client: {
        clientName: "ANDROID",
        clientVersion: "17.36.4",
        androidSdkVersion: 31,
        hl: "en", gl: "US",
      },
    },
  },
];

async function getPlayerData(videoId) {
  for (const c of CLIENTS) {
    try {
      const r = await fetch(
        `https://www.youtube.com/youtubei/v1/player?key=${API_KEY}&prettyPrint=false`,
        {
          method: "POST",
          headers: { "Content-Type": "application/json", ...c.headers },
          body: JSON.stringify({ videoId, context: c.context }),
        }
      );
      if (!r.ok) continue;
      const data = await r.json();
      if (data?.streamingData) return data;
    } catch { /* try next */ }
  }
  throw new Error("YouTube: could not get player data (all clients failed)");
}

function pickFormat(data, quality) {
  const formats  = data?.streamingData?.formats        || [];
  const adaptive = data?.streamingData?.adaptiveFormats || [];

  if (quality === "360p") {
    const f = formats.find(f => f.itag === 18);
    if (f?.url) return { type: "proxy", url: f.url };
  }
  if (quality === "720p") {
    const f = formats.find(f => f.itag === 22);
    if (f?.url) return { type: "proxy", url: f.url };
    // fall through to best progressive
  }
  if (quality === "1080p") {
    const video = adaptive
      .filter(f => f.mimeType?.startsWith("video/mp4") && f.height <= 1080)
      .sort((a, b) => b.height - a.height)[0];
    const audio = adaptive
      .filter(f => f.mimeType?.startsWith("audio/mp4"))
      .sort((a, b) => (b.bitrate || 0) - (a.bitrate || 0))[0];
    if (video?.url && audio?.url)
      return { type: "mux", videoUrl: video.url, audioUrl: audio.url };
  }
  // Fallback: best available progressive
  const best = formats.filter(f => f.url).sort((a, b) => (b.height || 0) - (a.height || 0))[0];
  if (best?.url) return { type: "proxy", url: best.url };
  throw new Error(`No playable format for ${quality}`);
}

// Get + cache the stream URL for 360p/720p (expires in 2 hours)
async function getStreamUrl(videoId, quality) {
  const key = `${videoId}_${quality}`;
  const hit = urlCache.get(key);
  if (hit && hit.exp > Date.now()) return hit.url;
  const data = await getPlayerData(videoId);
  const fmt  = pickFormat(data, quality);
  if (fmt.type !== "proxy") throw new Error(`${quality} requires mux, not proxy`);
  urlCache.set(key, { url: fmt.url, exp: Date.now() + 2 * 60 * 60 * 1000 });
  return fmt.url;
}

// ---------------------------------------------------------------------------
// 1080p: download + mux to file
// ---------------------------------------------------------------------------
function muxWithFfmpeg(videoUrl, audioUrl, outPath) {
  return new Promise((resolve, reject) => {
    const proc = spawn("ffmpeg", ["-y", "-i", videoUrl, "-i", audioUrl, "-c", "copy", outPath]);
    let err = "";
    proc.stderr.on("data", d => { err += d; process.stdout.write(d); });
    proc.on("error", e => reject(new Error(`ffmpeg not found: ${e.message}`)));
    proc.on("close", code => {
      if (code === 0) resolve(outPath);
      else reject(new Error(`ffmpeg (${code}): ${err.slice(-400)}`));
    });
  });
}

async function downloadMux(videoId) {
  const key = `${videoId}_1080p`;
  const filePath = path.join(CACHE_DIR, `${key}.mp4`);
  if (fs.existsSync(filePath) && fs.statSync(filePath).size > 0) return filePath;
  if (inFlight.has(key)) return inFlight.get(key);

  const job = (async () => {
    const data  = await getPlayerData(videoId);
    const fmt   = pickFormat(data, "1080p");
    if (fmt.type === "proxy") {
      // No separate audio — just download the progressive stream
      const r = await fetch(fmt.url);
      if (!r.ok) throw new Error(`Download failed: ${r.status}`);
      const ws = fs.createWriteStream(filePath);
      await pipeline(Readable.fromWeb(r.body), ws);
    } else {
      await muxWithFfmpeg(fmt.videoUrl, fmt.audioUrl, filePath);
    }
    if (!fs.existsSync(filePath) || fs.statSync(filePath).size === 0)
      throw new Error("No file produced");
    return filePath;
  })();

  inFlight.set(key, job);
  try { return await job; } finally { inFlight.delete(key); }
}

function serveFile(filePath, req, res) {
  const total = fs.statSync(filePath).size;
  Object.entries(CORS).forEach(([k, v]) => res.setHeader(k, v));
  res.setHeader("Content-Type", "video/mp4");
  res.setHeader("Accept-Ranges", "bytes");
  res.setHeader("Cache-Control", "public, max-age=3600");
  const range = req.headers.range;
  if (range) {
    const m = /bytes=(\d*)-(\d*)/.exec(range);
    let start = m?.[1] ? parseInt(m[1]) : 0;
    let end   = m?.[2] ? parseInt(m[2]) : total - 1;
    if (isNaN(start) || start < 0) start = 0;
    if (isNaN(end)   || end >= total) end = total - 1;
    if (start > end) { start = 0; end = total - 1; }
    res.status(206);
    res.setHeader("Content-Range",  `bytes ${start}-${end}/${total}`);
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
  try {
    const r = await fetch(
      `https://www.youtube.com/youtubei/v1/search?key=${API_KEY}&prettyPrint=false`,
      {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/120 Safari/537.36",
          "X-YouTube-Client-Name": "1",
          "X-YouTube-Client-Version": "2.20231121.08.00",
          "Origin": "https://www.youtube.com",
          "Referer": "https://www.youtube.com/",
        },
        body: JSON.stringify({
          query,
          context: { client: { clientName: "WEB", clientVersion: "2.20231121.08.00", hl: "en", gl: "US" } },
        }),
      }
    );
    if (!r.ok) throw new Error(`YouTube: ${r.status}`);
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
          title:     vr.title?.runs?.[0]?.text || "Unknown",
          channel:   vr.ownerText?.runs?.[0]?.text || "Unknown",
          thumbnail: vr.thumbnail?.thumbnails?.slice(-1)?.[0]?.url ||
                     `https://i.ytimg.com/vi/${vr.videoId}/hqdefault.jpg`,
          duration:  vr.lengthText?.simpleText || "",
          views:     vr.viewCountText?.simpleText || "",
        });
      }
    }
    res.json(results);
  } catch (err) {
    res.status(502).json({ error: `Search failed: ${err.message}` });
  }
});

// ---------------------------------------------------------------------------
// GET /ytstream?v=VIDEO_ID&q=360p — proxy YouTube CDN directly (360p/720p)
// ---------------------------------------------------------------------------
app.get("/ytstream", async (req, res) => {
  const videoId = req.query.v;
  const quality = req.query.q || "360p";
  if (!videoId || !/^[a-zA-Z0-9_-]{11}$/.test(videoId))
    return res.status(400).json({ error: "Bad video ID" });
  try {
    const url = await getStreamUrl(videoId, quality);
    const fetchHeaders = {
      "User-Agent": "com.google.ios.youtube/19.29.1 (iPhone16,2; U; CPU iOS 17_5_1 like Mac OS X;)",
    };
    if (req.headers.range) fetchHeaders["Range"] = req.headers.range;

    const upstream = await fetch(url, { headers: fetchHeaders });
    Object.entries(CORS).forEach(([k, v]) => res.setHeader(k, v));
    for (const h of ["content-type", "content-length", "content-range", "accept-ranges"]) {
      const v = upstream.headers.get(h);
      if (v) res.setHeader(h, v);
    }
    res.status(upstream.status);
    Readable.fromWeb(upstream.body).pipe(res);
  } catch (err) {
    if (!res.headersSent) res.status(502).json({ error: err.message });
  }
});

// ---------------------------------------------------------------------------
// GET /prepare?v=VIDEO_ID — kick off 1080p mux job
// GET /stream?v=VIDEO_ID  — wait for mux, serve file
// ---------------------------------------------------------------------------
app.get("/prepare", (req, res) => {
  const videoId = req.query.v;
  if (!videoId || !/^[a-zA-Z0-9_-]{11}$/.test(videoId))
    return res.status(400).json({ error: "Bad video ID" });
  const key = `${videoId}_1080p`;
  const filePath = path.join(CACHE_DIR, `${key}.mp4`);
  if (fs.existsSync(filePath) && fs.statSync(filePath).size > 0) return res.json({ ready: true });
  if (dlErrors.has(key)) {
    const msg = dlErrors.get(key); dlErrors.delete(key);
    return res.status(502).json({ ready: false, error: msg });
  }
  if (!inFlight.has(key)) {
    downloadMux(videoId).catch(e => {
      console.error("1080p error:", e.message);
      dlErrors.set(key, e.message);
    });
  }
  res.json({ ready: false });
});

app.get("/stream", async (req, res) => {
  const videoId = req.query.v;
  if (!videoId || !/^[a-zA-Z0-9_-]{11}$/.test(videoId))
    return res.status(400).json({ error: "Bad video ID" });
  try {
    const filePath = await downloadMux(videoId);
    serveFile(filePath, req, res);
  } catch (err) {
    if (!res.headersSent) res.status(502).json({ error: err.message });
  }
});

app.listen(PORT, () => console.log(`Listening on :${PORT}`));
