/**
 * YouTube Proxy — Express server
 */

import express from "express";
import { pipeline } from "stream/promises";
import { Readable } from "stream";
import { spawn } from "child_process";
import fs from "fs";
import path from "path";
import os from "os";
import { fileURLToPath } from "url";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const app = express();
const PORT = process.env.PORT || 8080;

const CACHE_DIR = path.join(os.tmpdir(), "yt-mux");
fs.mkdirSync(CACHE_DIR, { recursive: true });
const inFlight = new Map();

const CORS_HEADERS = {
  "Access-Control-Allow-Origin": "*",
  "Access-Control-Allow-Methods": "GET, OPTIONS",
  "Access-Control-Allow-Headers": "Range, Content-Type",
  "Access-Control-Expose-Headers": "Content-Length, Content-Range, Accept-Ranges",
};

const QUALITY_ITAGS = {
  "1080p": ["137", "248", "299", "303"],
  "720p":  ["22", "136", "247", "298", "302"],
  "360p":  ["18", "134", "243"],
};

app.use((req, res, next) => {
  Object.entries(CORS_HEADERS).forEach(([k, v]) => res.setHeader(k, v));
  if (req.method === "OPTIONS") return res.sendStatus(204);
  next();
});

// Serve frontend
app.use(express.static(path.join(__dirname, "public")));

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
          client: {
            clientName: "WEB",
            clientVersion: "2.20231121.08.00",
            hl: "en",
            gl: "US",
          },
        },
      }),
    });

    if (!r.ok) {
      const text = await r.text().catch(() => "");
      return res.status(502).json({ error: `YouTube search returned ${r.status}: ${text.slice(0, 200)}` });
    }

    const data = await r.json();

    // WEB client wraps results in twoColumnSearchResultsRenderer;
    // fall back to flat sectionListRenderer for other clients.
    const sections =
      data?.contents?.twoColumnSearchResultsRenderer?.primaryContents?.sectionListRenderer?.contents ||
      data?.contents?.sectionListRenderer?.contents ||
      [];

    const results = [];
    for (const section of sections) {
      const items = section?.itemSectionRenderer?.contents || [];
      for (const item of items) {
        const vr = item.videoRenderer;
        if (!vr || !vr.videoId) continue;
        results.push({
          id: vr.videoId,
          title: vr.title?.runs?.[0]?.text || "Unknown",
          channel: vr.ownerText?.runs?.[0]?.text || "Unknown",
          thumbnail:
            vr.thumbnail?.thumbnails?.slice(-1)?.[0]?.url ||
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
// GET /info?v=VIDEO_ID
// ---------------------------------------------------------------------------
app.get("/info", async (req, res) => {
  const videoId = req.query.v;
  if (!videoId || !/^[a-zA-Z0-9_-]{11}$/.test(videoId)) {
    return res.status(400).json({ error: "Missing or invalid video ID" });
  }
  try {
    const playerData = await fetchPlayerData(videoId);
    const streams = extractStreams(playerData, req);
    const details = playerData?.videoDetails || {};
    res.json({
      id: videoId,
      title: details.title || "Unknown",
      author: details.author || "Unknown",
      duration: parseInt(details.lengthSeconds || "0"),
      thumbnail: `https://i.ytimg.com/vi/${videoId}/hqdefault.jpg`,
      streams,
    });
  } catch (err) {
    res.status(502).json({ error: `Failed to fetch video info: ${err.message}` });
  }
});

// ---------------------------------------------------------------------------
// GET /ytstream?v=VIDEO_ID&q=360p — yt-dlp backed streaming (most reliable)
// ---------------------------------------------------------------------------
async function ytdlpGetUrl(videoId, format) {
  return new Promise((resolve, reject) => {
    const proc = spawn("yt-dlp", [
      "--no-warnings",
      "--get-url",
      "-f", format,
      "--",
      `https://www.youtube.com/watch?v=${videoId}`,
    ]);
    let out = "", err = "";
    proc.stdout.on("data", d => { out += d; });
    proc.stderr.on("data", d => { err += d; });
    proc.on("error", reject);
    proc.on("close", code => {
      const url = out.trim().split("\n")[0];
      if (code === 0 && url) resolve(url);
      else reject(new Error(`yt-dlp failed (${code}): ${err.slice(-300)}`));
    });
  });
}

app.get("/ytstream", async (req, res) => {
  const videoId = req.query.v;
  const quality = req.query.q || "360p";
  if (!videoId || !/^[a-zA-Z0-9_-]{11}$/.test(videoId)) {
    return res.status(400).json({ error: "Missing or invalid video ID" });
  }

  const fmtMap = {
    "360p":  "18/best[height<=360][ext=mp4]/best[height<=360]",
    "720p":  "22/best[height<=720][ext=mp4]/best[height<=720]",
    "1080p": "137+140/best[height<=1080][ext=mp4]/best[height<=1080]",
  };
  const fmt = fmtMap[quality] || fmtMap["360p"];

  let streamUrl;
  try {
    streamUrl = await ytdlpGetUrl(videoId, fmt);
  } catch (err) {
    console.error("yt-dlp error:", err.message);
    return res.status(502).json({ error: err.message });
  }

  const headers = {
    "User-Agent": "Mozilla/5.0 (compatible; FlyProxy/1.0)",
    "Referer": "https://www.youtube.com/",
    "Origin": "https://www.youtube.com",
  };
  if (req.headers["range"]) headers["Range"] = req.headers["range"];

  Object.entries(CORS_HEADERS).forEach(([k, v]) => res.setHeader(k, v));

  try {
    const upstream = await fetch(streamUrl, { headers, redirect: "follow" });
    res.status(upstream.status);
    res.setHeader("Content-Type", upstream.headers.get("Content-Type") || "video/mp4");
    res.setHeader("Cache-Control", "public, max-age=600");
    res.setHeader("Accept-Ranges", "bytes");
    const cl = upstream.headers.get("Content-Length");
    const cr = upstream.headers.get("Content-Range");
    const ar = upstream.headers.get("Accept-Ranges");
    if (cl) res.setHeader("Content-Length", cl);
    if (cr) res.setHeader("Content-Range", cr);
    if (ar) res.setHeader("Accept-Ranges", ar);
    await pipeline(Readable.fromWeb(upstream.body), res);
  } catch (err) {
    if (!res.headersSent) res.status(502).json({ error: err.message });
  }
});

// ---------------------------------------------------------------------------
// GET /proxy?url=ENCODED_URL
// ---------------------------------------------------------------------------
app.get("/proxy", async (req, res) => {
  const decoded = req.query.url;
  if (!decoded) return res.status(400).json({ error: "Missing url param" });

  try { new URL(decoded); } catch {
    return res.status(400).json({ error: "Invalid URL" });
  }

  const allowed = ["googlevideo.com", "youtube.com", "ytimg.com"];
  const targetHost = new URL(decoded).hostname;
  if (!allowed.some(d => targetHost.endsWith(d))) {
    return res.status(403).json({ error: "Domain not allowed" });
  }

  const headers = {
    "User-Agent": "Mozilla/5.0 (compatible; FlyProxy/1.0)",
    "Referer": "https://www.youtube.com/",
    "Origin": "https://www.youtube.com",
  };
  if (req.headers["range"]) headers["Range"] = req.headers["range"];

  try {
    const upstream = await fetch(decoded, { headers, redirect: "follow" });
    res.status(upstream.status);
    res.setHeader("Content-Type", upstream.headers.get("Content-Type") || "video/mp4");
    res.setHeader("Cache-Control", "public, max-age=3600");
    const cl = upstream.headers.get("Content-Length");
    const cr = upstream.headers.get("Content-Range");
    const ar = upstream.headers.get("Accept-Ranges");
    if (cl) res.setHeader("Content-Length", cl);
    if (cr) res.setHeader("Content-Range", cr);
    if (ar) res.setHeader("Accept-Ranges", ar);
    await pipeline(Readable.fromWeb(upstream.body), res);
  } catch (err) {
    if (!res.headersSent) res.status(502).json({ error: `Upstream fetch failed: ${err.message}` });
  }
});

// ---------------------------------------------------------------------------
// Mux helpers
// ---------------------------------------------------------------------------
const AUDIO_ITAGS = ["140", "251", "250", "249"];
const VIDEO_ITAGS_MUX = {
  "1080p": ["137", "248", "299", "303"],
  "720p":  ["136", "247", "298", "302"],
  "360p":  ["134", "243", "18"],
};

const STREAM_FETCH_HEADERS = {
  "User-Agent": "Mozilla/5.0 (compatible; FlyProxy/1.0)",
  "Referer": "https://www.youtube.com/",
  "Origin": "https://www.youtube.com",
};

async function downloadStream(url, destPath) {
  const res = await fetch(url, { headers: STREAM_FETCH_HEADERS, redirect: "follow" });
  if (!res.ok) {
    const body = await res.text().catch(() => "");
    throw new Error(`stream download ${res.status}: ${body.slice(0, 160)}`);
  }
  await pipeline(Readable.fromWeb(res.body), fs.createWriteStream(destPath));
}

async function muxToFile(videoId, quality) {
  const key = `${videoId}_${quality}`;
  const filePath = path.join(CACHE_DIR, `${key}.mp4`);

  if (fs.existsSync(filePath) && fs.statSync(filePath).size > 0) return filePath;
  if (inFlight.has(key)) return inFlight.get(key);

  const job = (async () => {
    const playerData = await fetchPlayerData(videoId);
    const all = [
      ...(playerData?.streamingData?.formats || []),
      ...(playerData?.streamingData?.adaptiveFormats || []),
    ];
    const itags = VIDEO_ITAGS_MUX[quality] || VIDEO_ITAGS_MUX["720p"];
    const videoStream = all.find(f => itags.includes(String(f.itag)) && f.url);
    const audioStream = all.find(f => AUDIO_ITAGS.includes(String(f.itag)) && f.url);
    if (!videoStream) throw new Error(`No ${quality} video stream found`);
    if (!audioStream) throw new Error("No audio stream found");

    const tmpPath = filePath + ".part";
    const videoTmp = path.join(CACHE_DIR, `${key}.v.tmp`);
    const audioTmp = path.join(CACHE_DIR, `${key}.a.tmp`);

    try {
      await downloadStream(videoStream.url, videoTmp);
      await downloadStream(audioStream.url, audioTmp);

      await new Promise((resolve, reject) => {
        const ff = spawn("ffmpeg", [
          "-y",
          "-i", videoTmp,
          "-i", audioTmp,
          "-map", "0:v:0", "-map", "1:a:0",
          "-c:v", "copy",
          "-c:a", "aac", "-b:a", "128k",
          "-movflags", "+faststart",
          "-f", "mp4",
          tmpPath,
        ], { stdio: ["ignore", "ignore", "pipe"] });

        let log = "";
        ff.stderr.on("data", d => { log += d.toString(); });
        ff.on("error", reject);
        ff.on("close", code => {
          if (code === 0) resolve();
          else reject(new Error(`ffmpeg exited ${code}: ${log.slice(-500)}`));
        });
      });

      fs.renameSync(tmpPath, filePath);
      return filePath;
    } finally {
      for (const f of [videoTmp, audioTmp]) {
        try { if (fs.existsSync(f)) fs.unlinkSync(f); } catch {}
      }
    }
  })();

  inFlight.set(key, job);
  try {
    return await job;
  } finally {
    inFlight.delete(key);
  }
}

// ---------------------------------------------------------------------------
// GET /stream?v=VIDEO_ID&q=720p
// ---------------------------------------------------------------------------
app.get("/stream", async (req, res) => {
  const videoId = req.query.v;
  const quality = req.query.q || "720p";
  if (!videoId || !/^[a-zA-Z0-9_-]{11}$/.test(videoId)) {
    return res.status(400).json({ error: "Missing or invalid video ID" });
  }

  let filePath;
  try {
    filePath = await muxToFile(videoId, quality);
  } catch (err) {
    console.error("mux error:", err.message);
    if (!res.headersSent) return res.status(502).json({ error: err.message });
    return;
  }

  const stat = fs.statSync(filePath);
  const total = stat.size;

  Object.entries(CORS_HEADERS).forEach(([k, v]) => res.setHeader(k, v));
  res.setHeader("Content-Type", "video/mp4");
  res.setHeader("Accept-Ranges", "bytes");
  res.setHeader("Cache-Control", "public, max-age=3600");

  const range = req.headers["range"];
  if (range) {
    const m = /bytes=(\d*)-(\d*)/.exec(range);
    let start = m && m[1] ? parseInt(m[1], 10) : 0;
    let end = m && m[2] ? parseInt(m[2], 10) : total - 1;
    if (isNaN(start) || start < 0) start = 0;
    if (isNaN(end) || end >= total) end = total - 1;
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
});

// ---------------------------------------------------------------------------
// GET /prepare?v=VIDEO_ID&q=720p
// ---------------------------------------------------------------------------
const muxErrors = new Map();

app.get("/prepare", (req, res) => {
  const videoId = req.query.v;
  const quality = req.query.q || "720p";
  if (!videoId || !/^[a-zA-Z0-9_-]{11}$/.test(videoId)) {
    return res.status(400).json({ error: "Missing or invalid video ID" });
  }
  Object.entries(CORS_HEADERS).forEach(([k, v]) => res.setHeader(k, v));

  const key = `${videoId}_${quality}`;
  const filePath = path.join(CACHE_DIR, `${key}.mp4`);

  if (fs.existsSync(filePath) && fs.statSync(filePath).size > 0) {
    return res.json({ ready: true });
  }
  if (muxErrors.has(key)) {
    const msg = muxErrors.get(key);
    muxErrors.delete(key);
    return res.status(502).json({ ready: false, error: msg });
  }
  if (!inFlight.has(key)) {
    muxToFile(videoId, quality).catch(e => {
      console.error("prepare mux:", e.message);
      muxErrors.set(key, e.message);
    });
  }
  res.json({ ready: false });
});

// ---------------------------------------------------------------------------
// Fetch YouTube player data
// ---------------------------------------------------------------------------
async function fetchPlayerData(videoId) {
  const API_KEY = "AIzaSyAO_FJ2SlqU8Q4STEHLGCilw_Y9_11qcW8";
  const endpoint = `https://www.youtube.com/youtubei/v1/player?key=${API_KEY}&prettyPrint=false`;
  const UA = "com.google.android.youtube/20.10.38 (Linux; U; Android 11) gzip";

  const body = {
    videoId,
    contentCheckOk: true,
    racyCheckOk: true,
    context: {
      client: {
        clientName: "ANDROID",
        clientVersion: "20.10.38",
        userAgent: UA,
        hl: "en",
        gl: "US",
      },
    },
  };

  const res = await fetch(endpoint, {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      "User-Agent": UA,
      "X-YouTube-Client-Name": "3",
      "X-YouTube-Client-Version": "20.10.38",
    },
    body: JSON.stringify(body),
  });

  if (!res.ok) {
    const text = await res.text().catch(() => "");
    throw new Error(`YouTube API returned ${res.status}: ${text.slice(0, 200)}`);
  }
  return res.json();
}

// ---------------------------------------------------------------------------
// Extract stream URLs
// ---------------------------------------------------------------------------
function extractStreams(playerData, req) {
  const base = `${req.protocol}://${req.get("host")}`;
  const progressive = playerData?.streamingData?.formats || [];
  const adaptive = playerData?.streamingData?.adaptiveFormats || [];
  const all = [...progressive, ...adaptive];
  const progItags = new Set(progressive.map(f => String(f.itag)));

  const streams = {};
  for (const [quality, itags] of Object.entries(QUALITY_ITAGS)) {
    let match = null;
    for (const itag of itags) {
      match = all.find(f => String(f.itag) === itag && f.url);
      if (match) break;
    }
    if (match) {
      const hasAudio = progItags.has(String(match.itag));
      streams[quality] = {
        proxyUrl: `${base}/proxy?url=${encodeURIComponent(match.url)}`,
        directUrl: match.url,
        mimeType: match.mimeType || "video/mp4",
        itag: match.itag,
        qualityLabel: match.qualityLabel || quality,
        hasAudio,
      };
    }
  }
  return streams;
}

app.listen(PORT, () => console.log(`Listening on :${PORT}`));
