import express from "express";
import { spawn } from "child_process";
import { pipeline } from "stream/promises";
import { Readable } from "stream";
import fs from "fs";
import path from "path";
import os from "os";
import { fileURLToPath } from "url";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const app = express();
const PORT = process.env.PORT || 8080;

const CACHE_DIR = path.join(os.tmpdir(), "yt-cache");
fs.mkdirSync(CACHE_DIR, { recursive: true });

const inFlight = new Map();
const dlErrors  = new Map();

const API_KEY = "AIzaSyAO_FJ2SlqU8Q4STEHLGCilw_Y9_11qcW8";
const YT_HEADERS = {
  "Content-Type": "application/json",
  "User-Agent": "com.google.android.youtube/17.36.4 (Linux; U; Android 12; GB) gzip",
  "X-YouTube-Client-Name": "3",
  "X-YouTube-Client-Version": "17.36.4",
};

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
// YouTube internal API — ANDROID sdkless client (no PO token needed)
// ---------------------------------------------------------------------------
async function getPlayerData(videoId) {
  const r = await fetch(
    `https://www.youtube.com/youtubei/v1/player?key=${API_KEY}&prettyPrint=false`,
    {
      method: "POST",
      headers: YT_HEADERS,
      body: JSON.stringify({
        videoId,
        context: {
          client: {
            clientName: "ANDROID",
            clientVersion: "17.36.4",
            // no androidSdkVersion → sdkless → no PO token required
          },
        },
      }),
    }
  );
  if (!r.ok) throw new Error(`YouTube player API: ${r.status}`);
  const data = await r.json();
  if (data?.playabilityStatus?.status === "ERROR")
    throw new Error(data.playabilityStatus.reason || "Video unavailable");
  return data;
}

function pickFormat(data, quality) {
  const formats  = data?.streamingData?.formats        || [];
  const adaptive = data?.streamingData?.adaptiveFormats || [];

  // Progressive (video+audio combined) formats
  const prog18 = formats.find(f => f.itag === 18); // 360p
  const prog22 = formats.find(f => f.itag === 22); // 720p

  if (quality === "360p" && prog18?.url) return { type: "single", url: prog18.url };
  if (quality === "720p" && prog22?.url) return { type: "single", url: prog22.url };

  // 1080p → best adaptive video + best audio (ffmpeg muxes)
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

  // Fallback: best progressive available
  const best = formats.filter(f => f.url).sort((a, b) => (b.height || 0) - (a.height || 0))[0];
  if (best?.url) return { type: "single", url: best.url };

  throw new Error(`No playable format found for ${quality}`);
}

async function downloadSingle(url, filePath) {
  const r = await fetch(url, { headers: { "User-Agent": YT_HEADERS["User-Agent"] } });
  if (!r.ok) throw new Error(`Stream fetch failed: ${r.status}`);
  const nodeStream = Readable.fromWeb(r.body);
  const ws = fs.createWriteStream(filePath);
  await pipeline(nodeStream, ws);
}

function muxWithFfmpeg(videoUrl, audioUrl, outPath) {
  return new Promise((resolve, reject) => {
    const proc = spawn("ffmpeg", [
      "-y", "-i", videoUrl, "-i", audioUrl,
      "-c", "copy", outPath,
    ]);
    let err = "";
    proc.stderr.on("data", d => { err += d; process.stdout.write(d); });
    proc.on("error", e => reject(new Error(`ffmpeg not found: ${e.message}`)));
    proc.on("close", code => {
      if (code === 0) resolve(outPath);
      else reject(new Error(`ffmpeg (${code}): ${err.slice(-400)}`));
    });
  });
}

async function downloadToFile(videoId, quality) {
  const key = `${videoId}_${quality}`;
  const filePath = path.join(CACHE_DIR, `${key}.mp4`);
  if (fs.existsSync(filePath) && fs.statSync(filePath).size > 0) return filePath;
  if (inFlight.has(key)) return inFlight.get(key);

  const job = (async () => {
    const data = await getPlayerData(videoId);
    const fmt  = pickFormat(data, quality);
    console.log(`[${videoId}] ${quality} → ${fmt.type}`);

    if (fmt.type === "single") {
      await downloadSingle(fmt.url, filePath);
    } else {
      await muxWithFfmpeg(fmt.videoUrl, fmt.audioUrl, filePath);
    }

    if (!fs.existsSync(filePath) || fs.statSync(filePath).size === 0)
      throw new Error("Download produced no file");
    return filePath;
  })();

  inFlight.set(key, job);
  try { return await job; }
  finally { inFlight.delete(key); }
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
          "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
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
  if (!videoId || !/^[a-zA-Z0-9_-]{11}$/.test(videoId))
    return res.status(400).json({ error: "Bad video ID" });

  const key = `${videoId}_${quality}`;
  const filePath = path.join(CACHE_DIR, `${key}.mp4`);

  if (fs.existsSync(filePath) && fs.statSync(filePath).size > 0) return res.json({ ready: true });

  if (dlErrors.has(key)) {
    const msg = dlErrors.get(key); dlErrors.delete(key);
    return res.status(502).json({ ready: false, error: msg });
  }
  if (!inFlight.has(key)) {
    downloadToFile(videoId, quality).catch(e => {
      console.error("download error:", e.message);
      dlErrors.set(key, e.message);
    });
  }
  res.json({ ready: false });
});

// ---------------------------------------------------------------------------
// GET /stream?v=VIDEO_ID&q=360p — wait for download, serve file with Range
// ---------------------------------------------------------------------------
app.get("/stream", async (req, res) => {
  const videoId = req.query.v;
  const quality = req.query.q || "360p";
  if (!videoId || !/^[a-zA-Z0-9_-]{11}$/.test(videoId))
    return res.status(400).json({ error: "Bad video ID" });
  try {
    const filePath = await downloadToFile(videoId, quality);
    serveFile(filePath, req, res);
  } catch (err) {
    if (!res.headersSent) res.status(502).json({ error: err.message });
  }
});

app.listen(PORT, () => console.log(`Listening on :${PORT}`));
