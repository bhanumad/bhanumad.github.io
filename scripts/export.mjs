// ARAAP data pump — runs in GitHub Actions. Reads the Fabric gold layer via a
// service principal and writes a compact data/crashes.json the dashboard loads.
import sql from 'mssql';
import { ClientSecretCredential } from '@azure/identity';
import { writeFileSync, mkdirSync } from 'node:fs';

const { AZ_TENANT_ID, AZ_CLIENT_ID, AZ_CLIENT_SECRET, SQL_SERVER, SQL_DB } = process.env;

const token = (await new ClientSecretCredential(AZ_TENANT_ID, AZ_CLIENT_ID, AZ_CLIENT_SECRET)
  .getToken('https://database.windows.net/.default')).token;

const pool = await new sql.ConnectionPool({
  server: SQL_SERVER, port: 1433, database: SQL_DB,
  options: { encrypt: true, trustServerCertificate: false, enableArithAbort: true },
  authentication: { type: 'azure-active-directory-access-token', options: { token } },
  connectionTimeout: 30000, requestTimeout: 300000
}).connect();

const q = `
  SELECT d.[year] AS y, s.severity_desc AS sev, loc.LGA_NAME AS lga,
         loc.latitude AS lat, loc.longitude AS lon, t.[hour] AS h,
         lt.light_condition_desc AS light, su.SURFACE_COND_DESC AS surf,
         loc.ROAD_TYPE AS road,
         ((DATEPART(weekday, d.full_date) + @@DATEFIRST - 2) % 7) AS wd
  FROM gold.fact_accident f
  LEFT JOIN gold.dim_date d  ON f.date_key = d.date_key
  LEFT JOIN gold.dim_time t  ON f.time_key = t.time_key
  LEFT JOIN gold.dim_severity s ON f.severity_key = s.severity_key
  LEFT JOIN gold.dim_location loc ON f.location_key = loc.location_key
  LEFT JOIN gold.dim_light_condition lt ON f.light_condition_key = lt.light_condition_key
  LEFT JOIN gold.dim_surface_condition su ON f.surface_cond_key = su.surface_cond_key`;

const rs = await pool.request().query(q);
await pool.close();

const lists = { sev: [], light: [], surf: [], road: [] };
const idx = (k, v) => { v = (v == null ? 'Unknown' : String(v)); const L = lists[k]; let i = L.indexOf(v); if (i < 0) { i = L.length; L.push(v); } return i; };
const lgaMap = new Map(); const lgaAgg = [];              // [name, latSum, lonSum, n]
const records = [];
for (const r of rs.recordset) {
  const name = r.lga || 'Unknown';
  let gi = lgaMap.get(name);
  if (gi === undefined) { gi = lgaAgg.length; lgaMap.set(name, gi); lgaAgg.push([name, 0, 0, 0]); }
  if (r.lat != null && r.lon != null) { const a = lgaAgg[gi]; a[1] += r.lat; a[2] += r.lon; a[3] += 1; }
  records.push([ r.y | 0, idx('sev', r.sev), gi, (r.h == null ? -1 : r.h | 0),
                 idx('light', r.light), idx('surf', r.surf), idx('road', r.road), (r.wd | 0) ]);
}
const lgas = lgaAgg.map(([name, la, lo, n]) => [name, n ? +(la / n).toFixed(4) : null, n ? +(lo / n).toFixed(4) : null]);

const out = {
  generated: new Date().toISOString(),
  total: records.length,
  years: [...new Set(records.map(x => x[0]))].filter(Boolean).sort(),
  sev: lists.sev, light: lists.light, surf: lists.surf, road: lists.road,
  lgas, records
};
mkdirSync('data', { recursive: true });
writeFileSync('data/crashes.json', JSON.stringify(out));
console.log('wrote data/crashes.json —', out.total, 'records,', lgas.length, 'LGAs');
