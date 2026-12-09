// Link-click tracker for the Telegram job alerts (deploy on Vercel with Root Directory = clicktracker).
// GET /api/open?j=<job_id>&s=<signature>
//   1. checks the signature (CLICK_TRACK_SECRET, same value as in GitHub secrets)
//   2. marks the job "Opened" in the Neon database, only if it is still "Not Reviewed"
//   3. redirects to the job's own link, looked up in the database (never taken from the URL)
import { neon } from "@neondatabase/serverless";
import { createHmac, timingSafeEqual } from "node:crypto";

const sign = (jobId, secret) => createHmac("sha256", secret).update(jobId).digest("hex").slice(0, 16);
const isWebLink = (u) => /^https?:\/\/[^\s]+$/i.test(u || "");

export default async function handler(req, res) {
  const secret = process.env.CLICK_TRACK_SECRET || "";
  const dbUrl = process.env.DATABASE_URL || "";
  const jobId = String(req.query.j || "");
  const sig = String(req.query.s || "");
  res.setHeader("Cache-Control", "no-store");
  res.setHeader("Referrer-Policy", "no-referrer");

  if (!secret || !dbUrl) return res.status(500).send("Tracker is not configured.");
  if (!/^[A-Za-z0-9_-]{1,64}$/.test(jobId)) return res.status(400).send("Bad link.");
  const want = sign(jobId, secret);
  if (sig.length !== want.length || !timingSafeEqual(Buffer.from(sig), Buffer.from(want))) {
    return res.status(403).send("This link is not valid.");
  }

  const sql = neon(dbUrl);
  let rows;
  try {
    rows = await sql`SELECT apply_url, job_url FROM jobs WHERE job_id = ${jobId}`;
  } catch (err) {
    console.error("lookup failed", err?.name);
    return res.status(503).send("Database not reachable. Please try the link again.");
  }
  if (!rows.length) return res.status(404).send("That job is no longer in the database.");
  const target = [rows[0].apply_url, rows[0].job_url].find(isWebLink);

  if (req.method === "GET") {           // ignore HEAD/OPTIONS from link scanners
    const now = new Date().toISOString().slice(0, 19) + "+00:00";   // same format as the Python code
    try {
      await sql`UPDATE jobs SET application_status = 'Opened', status_updated_at = ${now},
                status_source = 'link', updated_at = ${now}
                WHERE job_id = ${jobId} AND application_status = 'Not Reviewed'`;
    } catch (err) {
      console.error("status update failed", err?.name);   // still send you to the job
    }
  }
  if (!target) return res.status(404).send("This job has no application link.");
  return res.redirect(302, target);
}
